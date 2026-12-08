"""orca-lite run "<goal>" | resume <run_id> | status [run_id] | stop <run_id> | check | watchdog"""
import argparse
import contextlib
import os
import re
import shlex
import signal
import subprocess
import sys
import time

try:
    import tomllib
except ImportError:  # pragma: no cover - Python < 3.11
    sys.exit("orca-lite needs Python >= 3.11 (tomllib); this is " + sys.version.split()[0])

from .coordinator import Config, Coordinator, Stopped, Superseded, chain, resume
from .runtime import (Admission, Brain, Git, RunLock, Threads, _start_time, kill_all, kill_group, kill_marked, kill_pid,
                      reap_orphans, run_agent, run_marker, sh, state_root)
from .plan import json_candidates
from .store import Store

RUN_DEFAULTS = {
    "max_concurrent": 1, "max_attempts": 3, "max_review_rounds": 2, "agent_timeout": 1800,
    "planner_timeout": 0, "reviewer_timeout": 0, "verify": None, "verify_timeout": 0, "on_finish": "",
    "require_changes": True, "min_free_mb": 1024, "agent_mem_mb": 1024, "admission_spacing": 10, "admission_warmup": 120,
    "resource_wait_max": 3600, "max_resumes": 5, "setup": "", "stale_after": 120, "claim_ttl": 300,
    "notify_attempts": 8,
}
# field -> (type, minimum); bool is rejected where an int is expected
INTS = {"max_concurrent": 1, "max_attempts": 1, "max_review_rounds": 0, "min_free_mb": 0, "agent_mem_mb": 0,
        "max_resumes": 0, "notify_attempts": 1}
NUMS = {"agent_timeout": 1, "planner_timeout": 0, "reviewer_timeout": 0, "verify_timeout": 0, "admission_spacing": 0,
        "admission_warmup": 0,
        "resource_wait_max": 0, "stale_after": 1, "claim_ttl": 1}
ROLES = ("planner", "worker", "reviewer")


class ConfigError(SystemExit):
    pass


def validate_config(user):
    """F01: reject a bad config field by field, before any run is created. No built-in agents: every agent
    command must be written out (and checked with `orca-lite check`), so no default silently bypasses permissions."""
    errs = []
    run = {**RUN_DEFAULTS, **user.get("run", {})}
    for k in user.get("run", {}):
        if k not in RUN_DEFAULTS:
            errs.append(f"run.{k}: unknown field")
    for k, lo in INTS.items():
        v = run[k]
        if isinstance(v, bool) or not isinstance(v, int) or v < lo:
            errs.append(f"run.{k}: must be an integer >= {lo}, got {v!r}")
    for k, lo in NUMS.items():
        v = run[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v < lo:
            errs.append(f"run.{k}: must be a number >= {lo}, got {v!r}")
    if not isinstance(run["require_changes"], bool):
        errs.append(f"run.require_changes: must be true/false, got {run['require_changes']!r}")
    for k in ("verify", "setup", "on_finish"):
        if run[k] is not None and not isinstance(run[k], str):
            errs.append(f"run.{k}: must be a string")
    if not run["verify"]:
        errs.append('run.verify: required (a test command); write verify = "none" to deliver untested code on purpose')
    agents = user.get("agents")
    if not isinstance(agents, dict) or not agents:
        errs.append("agents: at least one [agents.<name>] with cmd = [...] is required")
        agents = {}
    for name, a in agents.items():
        cmd = a.get("cmd") if isinstance(a, dict) else None
        if not isinstance(cmd, list) or not cmd or not all(isinstance(c, str) and c for c in cmd):
            errs.append(f"agents.{name}.cmd: must be a non-empty list of non-empty strings")
            continue
        if sum(c.count("{prompt}") for c in cmd) > 1:
            errs.append(f"agents.{name}.cmd: {{prompt}} may appear at most once")
        if "{prompt}" in cmd[0]:
            errs.append(f"agents.{name}.cmd: the program name cannot be {{prompt}}")
        env = a.get("env", {})
        if not isinstance(env, dict) or not all(isinstance(v, str) for v in env.values()):
            errs.append(f"agents.{name}.env: must be a table of strings")
        fb = a.get("fallback")
        if fb is not None and fb not in agents:
            errs.append(f"agents.{name}.fallback: unknown agent {fb!r}")
        if fb == name:
            errs.append(f"agents.{name}.fallback: cannot fall back to itself")
        timeout = a.get("timeout")
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0):
            errs.append(f"agents.{name}.timeout: must be a number > 0")
    roles = user.get("roles", {})
    for r in ROLES:
        if r not in roles:
            errs.append(f"roles.{r}: required")
        elif roles[r] not in agents:
            errs.append(f"roles.{r}: unknown agent {roles[r]!r}")
    if errs:
        raise ConfigError("invalid config:\n  " + "\n  ".join(dict.fromkeys(errs)))
    return {"run": run, "roles": dict(roles), "agents": agents}


def load_config(path):
    if not os.path.exists(path):
        raise ConfigError(f"config not found: {path} (copy orca-lite.example.toml)")
    with open(path, "rb") as f:
        try:
            user = tomllib.load(f)
        except tomllib.TOMLDecodeError as e:
            raise ConfigError(f"config {path}: {e}") from None
    return validate_config(user)


def build(cfg, repo):
    r = cfg["run"]
    verify = None if r["verify"] == "none" else r["verify"]
    vt = r["verify_timeout"] or r["agent_timeout"]
    git = Git(repo, verify, vt, r["setup"] or None)
    fallbacks = {n: a["fallback"] for n, a in cfg["agents"].items() if a.get("fallback")}
    # R04: deadlines follow the real configured timeouts, including per-agent overrides
    longest_agent = max([r["agent_timeout"]] + [a.get("timeout") or 0 for a in cfg["agents"].values()])
    pt, rt = r["planner_timeout"] or r["agent_timeout"], r["reviewer_timeout"] or r["agent_timeout"]
    bt = max(pt, rt, longest_agent)  # phase deadline must cover the slowest real call
    conf = Config(r["max_concurrent"], r["max_attempts"], r["max_review_rounds"], cfg["roles"]["worker"],
                  tuple(cfg["agents"]), fallbacks, cfg["roles"]["planner"], cfg["roles"]["reviewer"],
                  resource_wait_max=r["resource_wait_max"], verified=verify is not None,
                  brain_deadline=bt + 120, verify_deadline=2 * vt + 300,  # merge-verify = setup + verify
                  task_deadline=longest_agent + 2 * vt + 600,  # setup + agent + verify + git
                  verify_cmd=verify or "")
    agents = {n: {**a} for n, a in cfg["agents"].items()}
    ex = Threads(agents, git, r["agent_timeout"], workers=r["max_concurrent"], require_changes=r["require_changes"])
    brain = Brain(agents, cfg["roles"]["worker"], git, r["agent_timeout"], planner_timeout=pt, reviewer_timeout=rt)
    admit = Admission(os.path.join(os.environ.get("ORCA_LITE_STATE", os.path.expanduser("~/.orca-lite")),
                                   "admission"), r["min_free_mb"], r["agent_mem_mb"], r["admission_spacing"],
                      r["admission_warmup"])
    return git, conf, ex, brain, admit


def config_sha(path):
    import hashlib
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def run_dir(repo, rid):
    return os.path.join(state_root(repo), rid)


def report(store, rid, repo):
    run = store.run(rid)
    lines = [f"# orca-lite run {rid}: {run['status']}", "", f"Goal: {run['goal']}"]
    if run["reason"]:
        lines.append(f"Reason: {run['reason']}")
    lines.append("")
    for t in store.tasks(rid):
        lines.append(f"- [{t['status']}] {t['id']} ({t['agent']}, {t['attempts']} attempts): {t['title']}")
        if t["status"] == "failed" and t["last_error"]:
            lines.append(f"  error: {t['last_error'].strip()[:300]}")
    if run["status"] == "completed":
        lines += ["", f"Result branch: orca-lite/{rid}  (merge with: git merge orca-lite/{rid})"]
    saved = subprocess.run(["git", "for-each-ref", "--format=%(refname)", f"refs/orca-lite/failed/{rid}/"], cwd=repo,
                           capture_output=True, text=True).stdout.split()
    if saved:
        lines += ["", "Work of failed attempts (kept; inspect with `git log -p <ref>`, recover with "
                      "`git checkout -b rescue <ref>`):"] + [f"- {r}" for r in saved]
    os.makedirs(run_dir(repo, rid), exist_ok=True)
    path = os.path.join(run_dir(repo, rid), "report.md")
    with open(path + ".tmp", "w") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(path + ".tmp", path)
    return path, "\n".join(lines)


HOOK_VARS = re.compile(r"\{(rid|status|report|notify_id)\}")


def render_hook(hook, vals):
    """Replace only the known placeholders, each shell-quoted; any other braces (JSON bodies...) stay as written."""
    return HOOK_VARS.sub(lambda m: shlex.quote(vals[m.group(1)]), hook)


def deliver(cfg, store, repo, now=None, only=None, skip=()):
    """F08: deliver due notifications from the outbox. At-least-once: the hook gets a stable {notify_id};
    a receiver that dedups on it sees each terminal state once."""
    now = now or time.time()
    for n in store.due_notifications(now):
        if (only and n["run_id"] != only) or n["run_id"] in skip:
            continue
        if not store.claim_notification(n["id"], now):
            continue  # another process is delivering it right now
        path, _ = report(store, n["run_id"], repo)
        hook = cfg["run"]["on_finish"]
        if not hook:
            store.notification_result(n["id"], False, "on_finish not configured", unconfigured=True, now=now)
            print(f"!!! {n['run_id']}: on_finish not configured, nothing delivered", file=sys.stderr)
            continue
        vals = {"rid": n["run_id"], "status": n["status"], "report": path, "notify_id": n["id"]}
        cmd = render_hook(hook, vals)
        rc, out = sh(["sh", "-c", cmd], repo, 120,
                     env={"ORCA_NOTIFY_ID": n["id"]}, pidfile=os.path.join(run_dir(repo, n["run_id"]), "pids", f"notify-{n['id']}"))
        store.notification_result(n["id"], rc == 0, None if rc == 0 else f"rc={rc}: {out.strip()[-300:]}",
                                  max_attempts=cfg["run"]["notify_attempts"], now=now)
        if rc:
            print(f"!!! on_finish failed for {n['id']} (rc={rc}); will retry with backoff", file=sys.stderr)


def owner_pid(owner):
    """pid if the recorded owner (pid + start time) is still that very process, else None."""
    try:
        pid, start = owner.split()[:2]
        return int(pid) if _start_time(int(pid)) == start else None
    except (AttributeError, ValueError):
        return None


def watchdog(cfg, store, repo, argv_prefix, spawn=None, kill=kill_pid, now=time.time, settle_s=10, cfg_sha=None):
    """Cron every 3 minutes. Project-wide mutex, then per run:
    dead coordinator (flock free) or hung one (heartbeat older than stale_after; verified pid+start) -> atomically
    claim a recovery (budget charged in the same transaction) -> spawn `resume --recovery <claim>`."""
    spawn = spawn or (lambda rid, claim, log: subprocess.Popen(
        [sys.executable, "-m", "orca_lite", *argv_prefix, "resume", rid, "--recovery", claim], cwd=repo,
        start_new_session=True, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT))
    mutex = RunLock(os.path.join(state_root(repo), "watchdog.lock"))
    if not mutex.try_acquire():
        return [("*", "another watchdog is running")]
    try:
        reap_orphans(state_root(repo))
        acted = []
        for run in store.db.execute("SELECT * FROM runs").fetchall():
            rid, live = run["id"], run["status"] in ("planning", "running")
            if not live:
                continue
            if cfg_sha and run["config_sha"] and run["config_sha"] != cfg_sha:
                # the config (verify / on_finish / agent commands) changed since this run started -- possibly by an
                # AI running without permission prompts. Never execute it automatically: a person must resume.
                store.event(rid, "config_changed", "orca-lite.toml changed since start; automatic recovery refused")
                print(f"!!! {rid}: orca-lite.toml changed since the run started; not auto-resuming. "
                      f"Check it, then `orca-lite resume {rid}`", file=sys.stderr)
                acted.append((rid, "config-changed"))
                continue
            if not run["instance"] and now() - run["created_at"] < 60:
                continue  # `run` has not taken over yet
            lock = RunLock(os.path.join(run_dir(repo, rid), "lock"))
            got = lock.try_acquire()
            if not got:
                pid = owner_pid(run["owner"])
                silent = now() - (run["heartbeat"] or run["created_at"]) > cfg["run"]["stale_after"]
                overdue = run["phase_deadline"] and now() > run["phase_deadline"] + cfg["run"]["stale_after"]
                if not (pid and (silent or overdue)):
                    lock.close()
                    continue  # alive and making progress, or not provably ours to kill
                store.event(rid, "hung", f"no heartbeat for {now() - (run['heartbeat'] or 0):.0f}s; killing pid {pid}")
                kill(pid)
                end = time.monotonic() + settle_s
                while not lock.try_acquire():
                    if time.monotonic() > end:
                        break
                    time.sleep(0.1)
                else:
                    acted.append((rid, "killed-hung"))
                if not acted or acted[-1] != (rid, "killed-hung"):
                    lock.close()
                    continue
            # claim WHILE holding the run lock: a person's `resume` cannot slip in between (it would need the lock)
            state, claim = store.claim_recovery(rid, cfg["run"]["max_resumes"], cfg["run"]["claim_ttl"], now())
            lock.release()
            if state == "claimed":
                with open(os.path.join(run_dir(repo, rid), "coordinator.log"), "a") as log:
                    spawn(rid, claim, log)
                acted.append((rid, "resumed"))
            elif state == "exhausted":
                store.finish_run(rid, "failed", f"coordinator died {run['resumes']} times; giving up")
                acted.append((rid, "gave-up"))
        changed = {r for r, what in acted if what == "config-changed"}
        if cfg_sha:  # same rule for notification hooks
            changed |= {r["id"] for r in store.db.execute("SELECT id, config_sha FROM runs").fetchall()
                        if r["config_sha"] and r["config_sha"] != cfg_sha}
        deliver(cfg, store, repo, now(), skip=changed)
        return acted
    finally:
        mutex.release()


def check_agents(cfg, repo):
    """`orca-lite check`: one real minimal call per agent, so a wrong flag order or a missing login shows up now."""
    ok = True
    for name, a in cfg["agents"].items():
        # the reply must survive the SAME parser planning uses (a word match let a broken format pass)
        rc, out = run_agent(a, 'Reply with one JSON object that has a single key "orca" whose value is the string '
                               '"ok". Output nothing else.', repo, 180)
        good = rc == 0 and any(c.get("orca") == "ok" for c in json_candidates(out))
        ok &= good
        print(f"{'OK  ' if good else 'FAIL'} {name}: {' '.join(a['cmd'])}  (rc={rc})"
              + ("" if good else f"\n     {out.strip()[-300:]!r}"))
    for role in ROLES:
        print(f"     role {role}: {' -> '.join(chain(cfg['roles'][role], {n: x.get('fallback') for n, x in cfg['agents'].items()}))}")
    return ok


def show_status(store, rid=None):
    rows = [store.run(rid)] if rid else store.db.execute("SELECT * FROM runs ORDER BY created_at DESC LIMIT 10").fetchall()
    now = time.time()
    for run in filter(None, rows):
        hb = f"{now - run['heartbeat']:.0f}s ago" if run["heartbeat"] else "never"
        print(f"{run['id']}  {run['status']:9} phase={run['phase'] or '-'}  heartbeat {hb}  resumes={run['resumes']}"
              f"  {run['goal'][:50]}")
        if run["reason"]:
            print(f"    reason: {run['reason']}")
        if run["resource_wait_since"]:
            print(f"    WAIT_RESOURCE for {now - run['resource_wait_since']:.0f}s")
        d = store.delivery(run["id"])
        if d:
            print(f"    notification {d['id']}: {d['state']} (attempts {d['attempts']})"
                  + (f" last error: {d['last_error']}" if d["last_error"] else ""))
        for t in store.tasks(run["id"]):
            print(f"    {t['status']:9} {t['id']}  [{t['agent']}] x{t['attempts']} {t['title']}")
        if rid:
            for e in reversed(store.events(run["id"], 15)):
                print(f"    {time.strftime('%H:%M:%S', time.localtime(e['ts']))} {e['kind']:16} "
                      f"{e['task_id'] or ''} {e['agent'] or ''} {(e['detail'] or '')[:80]}")


def main(argv=None):
    ap = argparse.ArgumentParser(prog="orca-lite")
    ap.add_argument("--repo", default=".")
    ap.add_argument("--config", default=None, help="default: <repo>/orca-lite.toml")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run").add_argument("goal")
    r = sub.add_parser("resume")
    r.add_argument("run_id")
    r.add_argument("--recovery", default=None, help=argparse.SUPPRESS)
    sub.add_parser("status").add_argument("run_id", nargs="?")
    sub.add_parser("stop").add_argument("run_id")
    sub.add_parser("check")
    sub.add_parser("watchdog")
    a = ap.parse_args(argv)

    repo = os.path.abspath(a.repo)
    cfg_path = os.path.abspath(a.config or os.path.join(repo, "orca-lite.toml"))

    if a.cmd == "status":
        show_status(Store(os.path.join(state_root(repo), "state.db")), a.run_id)
        return
    if a.cmd == "stop":  # needs no config: a person must be able to stop a run even if an AI trashed the config
        store = Store(os.path.join(state_root(repo), "state.db"))
        run = store.run(a.run_id) or sys.exit(f"no run {a.run_id}")
        if run["status"] in ("completed", "failed"):
            sys.exit(f"run {a.run_id} already {run['status']}; nothing to stop")
        store.stop_run(a.run_id, "stopped by user")  # watchdog never revives it; pending claims become void
        pid = owner_pid(run["owner"])
        if pid:
            with contextlib.suppress(ProcessLookupError):  # it may have exited a moment ago
                os.kill(pid, signal.SIGTERM)
        reap_orphans(state_root(repo))  # coordinator already dead: its agents must stop too (live runs untouched)
        print(f"run {a.run_id} stopped" + (f" (signalled coordinator {pid})" if pid else ""))
        return
    cfg = load_config(cfg_path)  # before any run exists: a bad config never leaves a dangling run
    store = Store(os.path.join(state_root(repo), "state.db"))
    if a.cmd == "check":
        sys.exit(0 if check_agents(cfg, repo) else 1)
    if a.cmd == "watchdog":
        for rid, what in watchdog(cfg, store, repo, ["--repo", repo, "--config", cfg_path], cfg_sha=config_sha(cfg_path)):
            print(f"watchdog: {rid} {what}")
        return
    git, conf, ex, brain, admit = build(cfg, repo)
    if a.cmd == "run":
        rid = store.create_run(a.goal)
    else:
        rid = a.run_id
        if not store.run(rid):
            sys.exit(f"no run {rid}")
    lock = RunLock(os.path.join(run_dir(repo, rid), "lock"))
    if not lock.try_acquire():
        sys.exit(f"run {rid} already has a live coordinator")
    owner = f"{os.getpid()} {_start_time(os.getpid())}"
    if a.cmd == "resume" and a.recovery and store.run(rid)["config_sha"] not in (None, config_sha(cfg_path)):
        sys.exit("resume refused: orca-lite.toml changed since the run started; resume it by hand after checking")
    if a.cmd == "run":
        git.init(rid)
        coord = Coordinator(store, rid, conf, ex, git, brain, admit=admit)
        store.take_over(rid, coord.instance, owner)
        store.set_run(rid, config_sha=config_sha(cfg_path))
        print(f"[run {rid}] started; if this process dies, `orca-lite watchdog` (cron) resumes it")
    else:
        try:
            coord = resume(store, rid, conf, ex, git, brain, recovery_id=a.recovery, owner=owner, admit=admit)
        except ValueError as e:
            sys.exit(f"resume refused: {e}")  # refused: nothing about the run was changed
        store.set_run(rid, config_sha=config_sha(cfg_path))  # only an ACCEPTED person's resume (re)approves it

    def on_term(*_):
        raise SystemExit(143)  # host shutdown / systemd: leave status as is, so the watchdog resumes after reboot
    signal.signal(signal.SIGTERM, on_term)
    try:
        coord.run(poll=1.0)
    except KeyboardInterrupt:
        kill_all()
        store.stop_run(rid, "interrupted by user (Ctrl-C)")
        print(f"\ninterrupted, agents stopped; continue with: orca-lite resume {rid}")
        os._exit(130)
    except Stopped as e:
        kill_all()
        kill_marked(run_marker(git.root))
        print(f"run {rid}: {e}")
        os._exit(0)
    except Superseded as e:
        kill_all()
        print(str(e))
        os._exit(75)
    except SystemExit:
        kill_all()
        kill_marked(run_marker(git.root))
        stopped = store.run(rid)["status"] == "stopped"
        store.event(rid, "sigterm", "coordinator terminated by `orca-lite stop`" if stopped else
                    "coordinator terminated (host shutdown?); watchdog will resume")
        os._exit(143)
    kill_marked(run_marker(git.root))  # R06: nothing of this run outlives it, not even daemons that left the group
    deliver(cfg, store, repo, only=rid)
    sys.exit(0 if store.run(rid)["status"] == "completed" else 1)


if __name__ == "__main__":
    main()
