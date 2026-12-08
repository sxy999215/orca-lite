"""Mutation check: put each fixed bug back (only that bug), run the tests, expect a failure.
Each mutation runs in a throwaway copy of the package; the real source is never touched.
Usage:  python3 tests/mutations.py            (all)
        python3 tests/mutations.py R01 F06    (by id prefix)"""
import os
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# (id, what the original bug was, file, old text, new text, test selection)
MUTATIONS = [
    # ---- 0.2.2 / 0.2.3 ----
    ("M5", "resume always sets running (empty-plan success)", "orca_lite/coordinator.py",
     'status = "running" if store.tasks(rid) else "planning"', 'status = "running"', "tests/test_props.py tests/test_recovery.py"),
    ("F01", "-p heuristic rejects claude's default", "orca_lite/cli.py",
     '    roles = user.get("roles", {})',
     '    for n, a in agents.items():\n        c_ = a.get("cmd") or []\n        for i, x in enumerate(c_[:-1]):\n'
     '            if x == "-p" and c_[i + 1].startswith("-"):\n                errs.append(f"agents.{n}: -p followed by flag")\n'
     '    roles = user.get("roles", {})', "tests/test_recovery.py"),
    ("F02", "planner call blocks the main loop", "orca_lite/coordinator.py",
     '                                                        self.phase_token))\n            return "wait", None',
     '                                                        self.phase_token))\n'
     '            import time as _t\n            while not self.phase_job[1].done():\n                _t.sleep(0.01)\n'
     '            return "wait", None', "tests/test_recovery.py::test_main_loop_keeps_beating_during_a_long_phase"),
    ("F03a", "watchdog ignores a pending claim (double spawn)", "orca_lite/store.py",
     '            if run["recovery_id"] and (run["recovery_deadline"] or 0) > now:\n                return "pending", None', "",
     "tests/test_recovery.py"),
    ("F03b", "no watchdog mutex", "orca_lite/cli.py",
     '    if not mutex.try_acquire():\n        return [("*", "another watchdog is running")]', "    mutex.try_acquire()",
     "tests/test_recovery.py"),
    ("F04", "planner/reviewer never switch AI", "orca_lite/coordinator.py", "            if cat in AGENT_DOWN:",
     "            if False:", "tests/test_props.py tests/test_recovery.py"),
    ("F05", "parent writes pidfile (crash window)", "orca_lite/runtime.py",
     '        args = ["sh", "-c", LAUNCH, pidfile, *args]', "        pass", "tests/test_process.py"),
    ("F06", "force-start an agent when memory is short", "orca_lite/coordinator.py",
     "            ok, why = self.admit(f\"task:{t['id']}\")  # re-checked before EVERY start; never forced when short\n"
     "            if not ok:",
     "            ok, why = self.admit(f\"task:{t['id']}\")  # re-checked before EVERY start; never forced when short\n"
     "            if not ok and self.s.running_dispatches(self.rid):", "tests/test_props.py"),
    ("F07", "read-only task gets committed", "orca_lite/runtime.py", "            if job.readonly:  # F07",
     "            if False:  # F07", "tests/test_recovery.py"),
    ("F08", "unconfigured notification counted as sent", "orca_lite/store.py",
     '                state, attempts = "unconfigured", n["attempts"]', '                state, attempts = "sent", n["attempts"]',
     "tests/test_recovery.py"),
    ("INV4", "delivered commit never finally verified", "orca_lite/coordinator.py",
     '        if self.cfg.verified and run["verified_sha"] != self.ws.tip():', "        if False:", "tests/test_n025.py tests/test_props.py"),
    ("FENCE", "stale instance may keep beating", "orca_lite/store.py",
     'WHERE id=? AND instance=?", (now or time.time(), rid, instance))',
     'WHERE id=? AND (instance=? OR 1)", (now or time.time(), rid, instance))', "tests/test_props.py tests/test_recovery.py"),
    ("SPAWN127", "agent that cannot start crashes instead of failing", "orca_lite/runtime.py",
     "    except OSError as e:  # not installed", "    except ZeroDivisionError as e:  # not installed",
     "tests/test_r024.py"),
    # ---- 0.2.4 ----
    ("R01a", "verify in the merge worktree (edited files bless a bad commit)", "orca_lite/runtime.py",
     "        ok, err = self.verify_commit(commit, f\"merge-verify-{job.dispatch_id}\", job)",
     "        ok, err = self.check(self.integ, \"merge-verify\")", "tests/test_r024.py"),
    ("R01b", "verify may modify tracked files", "orca_lite/runtime.py",
     "                if dirty or self.g(\"rev-parse\", \"HEAD\", cwd=path) != sha:", "                if False:",
     "tests/test_r024.py"),
    ("R01c", "final verify checks the worktree, not the commit", "orca_lite/runtime.py",
     '        ok, err = self.verify_commit(sha, f"final-verify-{uuid.uuid4().hex[:8]}", token)',
     '        ok, err = self.check(self.integ, "final-verify")',
     "tests/test_r024.py"),
    ("R02", "merge verify runs while holding the git lock", "orca_lite/runtime.py",
     '        ok, err = self.verify_commit(commit, f"merge-verify-{job.dispatch_id}", job)\n',
     '        with self.lock:\n            import time as _t; _t.sleep(3)\n'
     '        ok, err = self.verify_commit(commit, f"merge-verify-{job.dispatch_id}", job)\n',
     "tests/test_r024.py"),
    ("R03a", "stop leaves the recovery claim valid", "orca_lite/store.py",
     '            self.set_run(rid, status="stopped", reason=reason, recovery_id=None, recovery_deadline=None)',
     '            self.set_run(rid, status="stopped", reason=reason)', "tests/test_r024.py"),
    ("R03b", "claim take-over ignores run status", "orca_lite/store.py",
     '                if run["status"] not in ("planning", "running"):\n'
     '                    return f"run is {run[\'status\']}; a recovery claim cannot revive it"\n', "", "tests/test_r024.py tests/test_n025.py"),
    ("R03c", "resume writes status back unconditionally", "orca_lite/coordinator.py",
     "\"WHERE id=? AND instance=? AND status IN ('planning','running')\",", "\"WHERE id=? AND instance=?\",",
     "tests/test_r024.py"),
    ("R04a", "phase deadlines not enforced", "orca_lite/coordinator.py", "        self._deadlines(run)\n", "",
     "tests/test_r024.py"),
    ("R04b", "late merge may still move the branch", "orca_lite/runtime.py",
     '            if getattr(job, "cancelled", False):', "            if False:", "tests/test_r024.py tests/test_s026.py"),
    ("R05a", "admission ignores in-flight reservations", "orca_lite/runtime.py",
     "            reserved = sum(h[\"mb\"] for h in led[\"holds\"].values() if now - h[\"t\"] < self.warmup)",
     "            reserved = 0",
     "tests/test_r024.py"),
    ("R05c", "task reservation held across its own merge (self-deadlock)", "orca_lite/coordinator.py",
     "                self.release(f\"task:{t['id']}\")  # the worker is done: give its memory back BEFORE asking for the",
     "                pass  # the worker is done: give its memory back BEFORE asking for the", "tests/test_r024.py"),
    ("R05b", "unreadable memory treated as unlimited", "orca_lite/runtime.py",
     '                if led["holds"]:  # N04: ANY live hold, however old, blocks\n                    return False, "memory size unreadable: one heavy job at a time"',
     "                pass", "tests/test_r024.py"),
    ("R06a", "leader gone -> group members skipped", "orca_lite/runtime.py",
     "                if ours:\n", "                if False:\n", "tests/test_r024.py"),
    ("R06b", "grandchild holding the pipe stalls sh", "orca_lite/runtime.py",
     "        reader.join(2)\n        if reader.is_alive():", "        reader.join()\n        if reader.is_alive():",
     "tests/test_r024.py::test_r06_grandchild_holding_pipe_does_not_stall"),
    ("R06c", "no marker kill for escaped daemons", "orca_lite/runtime.py",
     "                    if needle in f.read():", "                    if False:", "tests/test_r024.py"),
    ("R07", "two deliverers both send", "orca_lite/cli.py",
     "        if not store.claim_notification(n[\"id\"], now):\n            continue", "        pass", "tests/test_r024.py"),
    ("R08", "read-only check by status only", "orca_lite/runtime.py",
     "        return self.g(\"rev-parse\", \"HEAD\", cwd=path), status, files",
     "        return self.g(\"rev-parse\", \"HEAD\", cwd=path), status, {}", "tests/test_r024.py"),
    ("R09a", "rc=0 refusal treated as format error", "orca_lite/runtime.py",
     "            why = explain_rc0(out)\n            raise BrainError(why or \"bad_output\"",
     "            why = None\n            raise BrainError(why or \"bad_output\"", "tests/test_r024.py"),
    ("SEC1", "watchdog executes a config changed since the run started", "orca_lite/cli.py",
     '            if cfg_sha and run["config_sha"] and run["config_sha"] != cfg_sha:', "            if False:",
     "tests/test_r024.py"),
    ("SEC2", "0.2.3 prepare(): no guard, branches off the (possibly rogue) branch name", "orca_lite/runtime.py",
     '            self.guard_integ()  # never branch a task off a ref an AI moved behind our back\n'
     '            self.g("worktree", "add", "-b", job.branch, job.path, self.expected_tip)',
     '            self.g("worktree", "add", "-b", job.branch, job.path, self.integ_branch)', "tests/test_r024.py"),
    ("AUD1", "terminal run can be resumed (re-review + 2nd notification)", "orca_lite/store.py",
     "            if run[\"status\"] in TERMINAL:  # finished means finished", "            if False:  # finished means finished",
     "tests/test_r024.py"),
    ("AUD3", "watchdog releases the run lock before claiming", "orca_lite/cli.py",
     "            state, claim = store.claim_recovery(rid, cfg[\"run\"][\"max_resumes\"], cfg[\"run\"][\"claim_ttl\"], now())\n"
     "            lock.release()",
     "            lock.release()\n"
     "            state, claim = store.claim_recovery(rid, cfg[\"run\"][\"max_resumes\"], cfg[\"run\"][\"claim_ttl\"], now())",
     "tests/test_r024.py"),
    ("AUD4a", "stop overwrites a finished run", "orca_lite/cli.py",
     '        if run["status"] in ("completed", "failed"):\n            sys.exit(f"run {a.run_id} already {run[\'status\']}; nothing to stop")',
     "        pass", "tests/test_r024.py"),
    ("AUD4b", "stop crashes if the coordinator just exited", "orca_lite/cli.py",
     "            with contextlib.suppress(ProcessLookupError):  # it may have exited a moment ago\n"
     "                os.kill(pid, signal.SIGTERM)",
     "            if True:\n                os.kill(pid, signal.SIGTERM)", "tests/test_r024.py"),
    ("AUD5", "planner and reviewer share one timeout", "orca_lite/runtime.py",
     "self.timeouts.get(role, self.timeout)", "self.timeout", "tests/test_r024.py"),
    ("AUD6", "on_finish rendered with str.format", "orca_lite/cli.py",
     "    return HOOK_VARS.sub(lambda m: shlex.quote(vals[m.group(1)]), hook)",
     "    return hook.format(**{k: shlex.quote(v) for k, v in vals.items()})", "tests/test_r024.py"),
    ("AUD7", "brain log names collide within a second", "orca_lite/runtime.py",
     'f"{role}-{agent}-{time.time_ns()}"', 'f"{role}-{int(time.time())}"', "tests/test_r024.py"),
    ("AUD8", "RunLock never closes its fd", "orca_lite/runtime.py",
     "        self.f.close()", "        pass", "tests/test_r024.py"),
    # ---- 0.2.5 (review of 0.2.4) ----
    ("N01a", "finished phase job keeps its deadline", "orca_lite/coordinator.py",
     "        self.s.set_run(self.rid, phase_deadline=None)", "        pass", "tests/test_n025.py"),
    ("N01b", "new phase inherits the old deadline", "orca_lite/store.py",
     '            run_cols.setdefault("phase_deadline", None)', "            pass", "tests/test_n025.py"),
    ("N02", "loop keeps running after BLOCKED", "orca_lite/coordinator.py",
     "        if self._ended():\n            return True  # N02", "        if False:\n            return True  # N02",
     "tests/test_n025.py tests/test_s026.py"),
    ("N03a", "finish_run may overwrite a terminal run", "orca_lite/store.py",
     "            if run[\"status\"] in TERMINAL:\n                return False  # N03",
     "            if False:\n                return False  # N03", "tests/test_n025.py"),
    ("N03b", "no database-level terminal lock", "orca_lite/store.py",
     "  WHEN OLD.status IN ('completed', 'failed') AND NEW.status != OLD.status",
     "  WHEN 0", "tests/test_n025.py"),
    ("N04", "holds expire after warmup even when memory is unknown", "orca_lite/runtime.py",
     '            led["holds"] = {k: h for k, h in led["holds"].items() if _owner_alive(h["owner"])}',
     '            led["holds"] = {k: h for k, h in led["holds"].items() if now - h["t"] < self.warmup and _owner_alive(h["owner"])}',
     "tests/test_n025.py"),
    ("N05", "brain attempts share one scratch dir", "orca_lite/runtime.py",
     '        attempt = f"{role}-{uuid.uuid4().hex[:8]}"', '        attempt = role', "tests/test_n025.py"),
    ("N06", "only the leaf cgroup is checked", "orca_lite/runtime.py",
     "    for i in range(len(parts), -1, -1):", "    for i in range(len(parts), len(parts) - 1, -1):",
     "tests/test_n025.py"),
    ("N07", "unbounded output buffer", "orca_lite/runtime.py",
     "            elif len(buf) > OUT_MAX:", "            elif False:", "tests/test_n025.py"),
    # ---- 0.2.6 ----
    ("S01", "resume keeps the dead instance's phase deadline", "orca_lite/coordinator.py",
     '"UPDATE runs SET status=?, reason=NULL, phase=?, phase_deadline=NULL, "',
     '"UPDATE runs SET status=?, reason=NULL, phase=?, "', "tests/test_s026.py"),
    ("S02", "dispatch trusts the tick's stale snapshot", "orca_lite/coordinator.py",
     "        if self._ended():\n            return  # S02", "        if False:\n            return  # S02",
     "tests/test_s026.py tests/test_iso026.py"),
    ("S03a", "worker ignores cancellation", "orca_lite/runtime.py",
     '        cancelled = lambda: getattr(job, "cancelled", False)', '        cancelled = lambda: False',
     "tests/test_s026.py tests/test_iso026.py"),
    ("S03b", "task deadline does not cancel the job", "orca_lite/coordinator.py",
     "                job.cancel(_kill)  # T01: no new process may start",
     "                pass  # T01: no new process may start", "tests/test_s026.py"),
    ("S04a", "git output truncated like a log", "orca_lite/runtime.py",
     'capture="full", token=token)  # S04: output is data', 'token=token)  # S04: output is data',
     "tests/test_s026.py"),
    ("S04b", "planner JSON truncated like a log", "orca_lite/runtime.py",
     'self.git.pid(attempt), capture="full", token=token)', 'self.git.pid(attempt), token=token)',
     "tests/test_s026.py"),
    ("T02", "start_dispatch does not re-check the run inside its transaction", "orca_lite/store.py",
     '            if status in TERMINAL or status == "stopped":  # T02', '            if False:  # T02', "tests/test_s026.py"),
    ("T01a", "check-then-spawn not atomic (cancel can slip between)", "orca_lite/runtime.py",
     "            if token.cancelled:\n                return 125, \"[cancelled: not started]\"",
     "            if False:\n                return 125, \"[cancelled: not started]\"", "tests/test_s026.py"),
    ("T01b", "started processes not registered with the job", "orca_lite/runtime.py",
     "            token.pgids.add(p.pid)", "            pass", "tests/test_s026.py"),
    ("T01c", "phase expiry does not cancel the attempt's token", "orca_lite/coordinator.py",
     "                self.phase_token.cancel(_kill)  # T01", "                pass  # T01", "tests/test_s026.py"),
    ("CDX1", "parser glues first { .. last } (0.2.6 Codex echo failure)", "orca_lite/runtime.py",
     "    for cand in reversed(cands):", "    for cand in [json.loads(out[out.find('{'):out.rfind('}') + 1])]:",
     "tests/test_codex_echo.py"),
    ("CDX2", "echoed prompt example taken as the answer", "orca_lite/runtime.py",
     "        if echoed and k in in_prompt and seen[k] <= in_prompt[k]:", "        if False:",
     "tests/test_codex_echo.py"),
    ("CDX3", "check greps a word instead of parsing JSON", "orca_lite/cli.py",
     '        good = rc == 0 and any(c.get("orca") == "ok" for c in json_candidates(out))',
     '        good = rc == 0', "tests/test_codex_echo.py"),
    ("RUN2a", "caches committed with the work", "orca_lite/runtime.py",
     "        setup_paths = [p for p in getattr(job, \"setup_paths\", []) if p] + caches",
     "        setup_paths = [p for p in getattr(job, \"setup_paths\", []) if p]", "tests/test_calc_run.py"),
    ("RUN2b", "planner not told the verify command / dependency rule", "orca_lite/runtime.py",
     "        if self.git.verify:\n            prompt +=", "        if False:\n            prompt +=",
     "tests/test_calc_run.py"),
    ("RUN2c", "worker not told the verify command", "orca_lite/coordinator.py",
     "            if self.cfg.verify_cmd:", "            if False:", "tests/test_calc_run.py"),
    ("A1", "watchdog killpg()s a coordinator that is not a group leader", "orca_lite/cli.py",
     "spawn=None, kill=kill_pid,", "spawn=None, kill=kill_group,", "tests/test_audit5.py"),
    ("A2", "refused resume re-approves the (tampered) config", "orca_lite/cli.py",
     '    if a.cmd == "resume" and a.recovery and store.run(rid)["config_sha"] not in (None, config_sha(cfg_path)):',
     '    store.set_run(rid, config_sha=config_sha(cfg_path))\n'
     '    if a.cmd == "resume" and a.recovery and store.run(rid)["config_sha"] not in (None, config_sha(cfg_path)):',
     "tests/test_audit5.py"),
    ("A4", "timed-out task worktree removed under its worker", "orca_lite/coordinator.py",
     "        if cleanup:  # a timed-out job's worktree", "        if True:  # a timed-out job's worktree",
     "tests/test_audit5.py"),
    ("A4b", "cancelled job still runs git add/commit", "orca_lite/runtime.py",
     'capture="full", token=token)  # S04: output is data', 'capture="full")  # S04: output is data',
     "tests/test_audit5.py"),
    ("A5", "echo detection by verbatim prompt text", "orca_lite/runtime.py",
     "    echoed = (bool(in_prompt) and all(k in seen for k in in_prompt)) or (bool(opening) and opening in alnum(out[-SCAN_MAX:]))",
     "    echoed = prompt.strip()[:120] in out", "tests/test_audit5.py"),
    ("SH1", "state kept inside the project (0.2.6 rev5 layout)", "orca_lite/runtime.py",
     "    if os.path.isfile(os.path.join(legacy, \"state.db\")):", "    if True:", "tests/test_state_home.py"),
    ("SH2", "same-named repos share one state dir", "orca_lite/runtime.py",
     "{hashlib.sha1(repo.encode()).hexdigest()[:12]}", "x", "tests/test_state_home.py"),
    ("SH3", "state dir not pinned (watchdog with another env splits the state)", "orca_lite/runtime.py",
     "    if pin and os.path.isfile(pin):", "    if False:", "tests/test_state_home.py"),
    ("RV1", "pin skipped when .git is a file (worktree/submodule)", "orca_lite/runtime.py",
     "if gdir and os.path.isdir(gdir) else None", "if gdir and os.path.isdir(gdir) and os.path.isdir(os.path.join(repo, \".git\")) else None",
     "tests/test_rev6_review.py"),
    ("RV2", "reap_orphans leaks the fd of a live run's lock", "orca_lite/runtime.py",
     "            lock.close()  # a live run: leave it alone, but do not leak the fd", "            pass", "tests/test_rev6_review.py"),
    ("RV3", "echo detection only by parsed JSON (folded echo slips through)", "orca_lite/runtime.py",
     " or (bool(opening) and opening in alnum(out[-SCAN_MAX:]))", "", "tests/test_rev6_review.py"),
    ("STP1", "stop leaves a dead coordinator's agents running", "orca_lite/cli.py",
     "        reap_orphans(state_root(repo))  # coordinator already dead", "        pass  #", "tests/test_stop_orphans.py"),
    ("SV1", "failed attempt not salvaged (coordinator)", "orca_lite/coordinator.py",
     "salvage=None if ok else", "salvage=None if True else", "tests/test_props.py"),
    ("SV1e", "failed attempt not salvaged (end to end)", "orca_lite/coordinator.py",
     "salvage=None if ok else", "salvage=None if True else", "tests/test_salvage.py"),
    ("SV2", "merged attempt salvaged too (duplicate refs)", "orca_lite/coordinator.py",
     "salvage=None if ok else", "salvage=None if False else", "tests/test_props.py"),
    ("SV3", "stale/late result's work not salvaged", "orca_lite/coordinator.py",
     "self.ws.cleanup(o.job, salvage=\"stale result (attempt superseded or timed out)\")", "self.ws.cleanup(o.job)",
     "tests/test_props.py"),
    ("SV4", "only committed work salvaged (uncommitted lost)", "orca_lite/runtime.py",
     "if run(\"read-tree\", \"HEAD\")[0] or run(\"add\", \"-A\")[0]:", "if run(\"read-tree\", \"HEAD\")[0]:",
     "tests/test_salvage.py"),
    ("SV5", "salvage leaves its temp index behind", "orca_lite/runtime.py",
     "                os.remove(idx)", "                pass", "tests/test_salvage.py"),
    ("SV6", "attempt that changed nothing still gets a ref", "orca_lite/runtime.py",
     "if rc or tree.strip() == base:", "if rc:", "tests/test_salvage.py"),
    ("SV7", "report does not list salvaged work", "orca_lite/cli.py",
     "+ [f\"- {r}\" for r in saved]", "+ []", "tests/test_salvage.py"),
    ("R09b", "mutual fallback rejected", "orca_lite/cli.py", '    roles = user.get("roles", {})',
     '    if any(a.get("fallback") and agents.get(a["fallback"], {}).get("fallback") == n for n, a in agents.items()):\n'
     '        errs.append("agents: fallback cycle")\n    roles = user.get("roles", {})', "tests/test_recovery.py tests/test_r024.py"),
]


_BASELINE = {}


def _pytest(cwd, tests, timeout=900):
    try:
        r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", *tests.split()],
                           cwd=cwd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return None, ""
    return r.returncode, r.stdout + r.stderr


def classify(rc, out):
    """S05: only a real test FAILURE counts as caught. pytest rc: 0 pass, 1 tests failed, 2 interrupted/collection
    error, 3 internal error, 4 usage error, 5 no tests collected. Collection/import errors are INVALID even when
    pytest reports rc 1 together with them."""
    if rc is None:
        return "TIMEOUT"
    if rc == 0:
        return "MISSED"
    collection_error = rc != 1 or "ERROR collecting" in out or "errors during collection" in out \
        or re.search(r"^E +(ModuleNotFoundError|ImportError|SyntaxError|IndentationError)", out, re.M)
    if collection_error:
        return "INVALID"
    return "CAUGHT" if re.search(r"\b\d+ failed\b", out) else "INVALID"


def _copy(tmp):
    dst = os.path.join(tmp, "orca-lite")
    shutil.copytree(ROOT, dst, ignore=shutil.ignore_patterns(".git", ".orca-lite", "__pycache__", ".hypothesis",
                                                             "evidence"))
    return dst


def run_one(mutation):
    """-> (id, status, what, detail). status: CAUGHT | MISSED | INVALID | TIMEOUT | STALE | BASELINE-FAIL."""
    mid, what, path, old, new, tests = mutation
    if tests not in _BASELINE:  # the selection must pass WITHOUT the mutation, or a "catch" proves nothing
        with tempfile.TemporaryDirectory() as tmp:
            rc, out = _pytest(_copy(tmp), tests)
        _BASELINE[tests] = (rc == 0, out)
    if not _BASELINE[tests][0]:
        return mid, "BASELINE-FAIL", what, "selection fails without the mutation"
    with tempfile.TemporaryDirectory() as tmp:
        dst = _copy(tmp)
        f = os.path.join(dst, path)
        src = open(f).read()
        if src.count(old) != 1:
            return mid, "STALE", what, f"pattern found {src.count(old)}x in {path}"
        open(f, "w").write(src.replace(old, new))
        try:  # a mutant that does not even compile proves nothing about the tests
            compile(open(f).read(), f, "exec")
        except SyntaxError as e:
            return mid, "INVALID", what, f"mutant does not compile: {e}"
        rc, out = _pytest(dst, tests)
        first = next((ln.strip() for ln in out.splitlines() if ln.startswith(("E ", "FAILED", "ERROR"))), "")
        return mid, classify(rc, out), what, first[:110]


def _baseline(tests):
    with tempfile.TemporaryDirectory() as tmp:
        rc, out = _pytest(_copy(tmp), tests)
    return tests, (rc == 0, out)


def run(selected, jobs=1):
    """jobs > 1: baselines and mutants run in parallel (each in its own throwaway copy)."""
    from concurrent.futures import ThreadPoolExecutor
    todo = [m for m in MUTATIONS if not selected or any(m[0].startswith(x) for x in selected)]
    with ThreadPoolExecutor(jobs) as pool:
        for tests, res in pool.map(_baseline, sorted({m[5] for m in todo})):
            _BASELINE[tests] = res
        results = list(pool.map(run_one, todo))
    for mid, status, what, detail in results:
        print(f"{status:13} {mid:9} {what}\n          {detail}", flush=True)
    caught = sum(r[1] == "CAUGHT" for r in results)
    print(f"\n{caught}/{len(results)} mutations caught" +
          "".join(f", {sum(r[1] == k for r in results)} {k}" for k in ("MISSED", "INVALID", "TIMEOUT", "STALE",
                                                                       "BASELINE-FAIL") if any(r[1] == k for r in results)))
    return 0 if caught == len(results) else 1


if __name__ == "__main__":
    args = sys.argv[1:]
    j = 1
    if "-j" in args:
        i = args.index("-j")
        j = int(args[i + 1])
        del args[i:i + 2]
    sys.exit(run(args, j))
