"""Real side effects: agent subprocesses, git worktrees, thread pool, planner/reviewer brain."""
import contextlib
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

from .coordinator import Outcome
from .plan import SCAN_MAX, PlanError, extract_json, json_candidates, validate

LIVE, LIVE_LOCK = set(), threading.Lock()
OUT_MAX = 1024 * 1024  # N07: log/chatter output kept in memory (tail only)
STRUCT_MAX = 64 * 1024 * 1024  # S04: structured output (git, planner/reviewer JSON) kept whole up to this
TERM_GRACE = 3

# Supervised launcher (F05): the CHILD records "pid starttime" before exec'ing the real command, so a parent that
# dies between fork and bookkeeping still leaves a pidfile the reaper can act on. $0 = pidfile, "$@" = command.
LAUNCH = ('st=$(awk \'{sub(/.*\\) /,""); print $20}\' /proc/$$/stat) && printf "%s %s" $$ "$st" > "$0.tmp" '
          '&& mv -f "$0.tmp" "$0" && exec "$@"')


def _start_time(pid):
    """Process start tick from /proc; guards pidfile kills against pid reuse."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def _group_members(pg):
    out = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                with open(f"/proc/{d}/stat") as f:
                    fields = f.read().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[2]) == pg and fields[0] != "Z":
                out.append(int(d))
    return out


def _group_alive(pg):
    """Any non-zombie process left in group pg? (killpg(pg, 0) also succeeds for unreaped zombies.)"""
    try:
        os.killpg(pg, 0)
    except (ProcessLookupError, PermissionError):
        return False
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                with open(f"/proc/{d}/stat") as f:
                    fields = f.read().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[2]) == pg and fields[0] != "Z":  # fields: state, ppid, pgrp, ...
                return True
    return False


def kill_group(pg, grace=TERM_GRACE):
    """TERM, bounded wait, then KILL."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pg, signal.SIGTERM)
        end = time.monotonic() + grace
        while time.monotonic() < end and _group_alive(pg):
            time.sleep(0.05)
        if _group_alive(pg):
            os.killpg(pg, signal.SIGKILL)


def kill_pid(pid, grace=TERM_GRACE):
    """One process (TERM, bounded wait, KILL). For the coordinator: it need not lead a process group (nohup, cron,
    systemd...), so killpg would silently miss it. Its children are reaped separately (pidfiles / marker)."""
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.kill(pid, signal.SIGTERM)
        end = time.monotonic() + grace
        while time.monotonic() < end and _start_state(pid) not in ("Z", None):
            time.sleep(0.05)
        if _start_state(pid) not in ("Z", None):
            os.kill(pid, signal.SIGKILL)


def kill_all():
    """Stop every process group this process started (Ctrl-C / SIGTERM / stop)."""
    with LIVE_LOCK:
        groups = list(LIVE)
    for pg in groups:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pg, signal.SIGTERM)
    end = time.monotonic() + TERM_GRACE
    while time.monotonic() < end and any(_group_alive(pg) for pg in groups):
        time.sleep(0.05)
    for pg in groups:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(pg, signal.SIGKILL)


def kill_pidfiles(d):
    """Kill process groups recorded by a dead orca-lite instance. Only a pid whose start time still matches is
    ours (never other projects' processes). Unparseable files are left alone; .tmp files belong to their writer."""
    for name in os.listdir(d) if os.path.isdir(d) else []:
        path = os.path.join(d, name)
        try:
            pid, start = open(path).read().split()
            pid = int(pid)
        except (ValueError, OSError):
            continue
        if _start_time(pid) == start:
            kill_group(pid)
        else:
            # R06: the leader is gone, but members of its group may live on. Kill only those that carry this run's
            # marker (pid reuse can put an unrelated process into a recycled group id); warn about the rest.
            marker = f"{MARKER}={run_marker(os.path.dirname(os.path.abspath(d)))}\0".encode()
            for m in _group_members(pid):
                try:
                    with open(f"/proc/{m}/environ", "rb") as f:
                        ours = marker in f.read()
                except OSError:
                    continue
                if ours:
                    with contextlib.suppress(ProcessLookupError, PermissionError):
                        os.kill(m, signal.SIGKILL)
                else:
                    print(f"orca-lite: process {m} in recycled group {pid} is not ours; left alone", file=sys.stderr)
        if not name.endswith(".tmp"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(path)


MARKER = "ORCA_LITE_RUN"


def run_marker(run_root):
    """Every child of a coordinator carries ORCA_LITE_RUN=<run dir> in its environment (inherited by daemons too)."""
    return os.path.realpath(run_root)


def kill_marked(marker, grace=TERM_GRACE):
    """R06: kill processes that left their process group (setsid / daemonized) but still carry the run marker."""
    needle = f"{MARKER}={marker}\0".encode()
    me, hits = os.getpid(), []
    for d in os.listdir("/proc"):
        if d.isdigit() and int(d) != me:
            try:
                with open(f"/proc/{d}/environ", "rb") as f:
                    if needle in f.read():
                        hits.append(int(d))
            except OSError:
                continue
    for pid in hits:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, signal.SIGTERM)
    end = time.monotonic() + grace
    while time.monotonic() < end and any(_start_state(p) not in ("Z", None) for p in hits):
        time.sleep(0.05)
    for pid in hits:
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, signal.SIGKILL)
    return hits


def _start_state(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0]
    except OSError:
        return None


def reap_orphans(state_dir, skip=None):
    """Kill agents of every run whose coordinator is dead (lock free). Live runs' agents are never touched."""
    for rid in os.listdir(state_dir) if os.path.isdir(state_dir) else []:
        pids = os.path.join(state_dir, rid, "pids")
        if rid == skip or not os.path.isdir(pids):
            continue
        lock = RunLock(os.path.join(state_dir, rid, "lock"))
        if lock.try_acquire():
            kill_pidfiles(pids)
            kill_marked(run_marker(os.path.join(state_dir, rid)))
            lock.release()
        else:
            lock.close()  # a live run: leave it alone, but do not leak the fd


class OutputTooLarge(RuntimeError):
    """Structured output exceeded STRUCT_MAX: reported, never silently cut (S04)."""


def sh(args, cwd, timeout=None, stdin=None, env=None, pidfile=None, capture="tail", token=None):
    """capture="tail": logs/chatter, keep the last OUT_MAX bytes (marked). capture="full": structured data (git output,
    planner/reviewer JSON) is kept whole up to STRUCT_MAX; beyond that the command is killed and OutputTooLarge
    raised. Structured data is never silently truncated."""
    """Run in its own process group; timeout -> TERM then KILL of the whole tree. With a pidfile the child
    registers itself (see LAUNCH) before running the command. Output is read by a thread, so a grandchild that
    keeps our stdout pipe open after the command exits cannot hold us until the timeout (R06)."""
    if pidfile:
        os.makedirs(os.path.dirname(pidfile), exist_ok=True)
        args = ["sh", "-c", LAUNCH, pidfile, *args]
    def spawn():
        return subprocess.Popen(args, cwd=cwd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, start_new_session=True, env={**os.environ, **(env or {})})
    if token is not None:  # T01: "not cancelled?" and "start + register" are one step under the job's lock
        with token.lock:
            if token.cancelled:
                return 125, "[cancelled: not started]"
            p = spawn()
            token.pgids.add(p.pid)
    else:
        p = spawn()
    with LIVE_LOCK:
        LIVE.add(p.pid)
    buf, dropped, overflow = bytearray(), [0], [False]

    def read():  # N07: bounded memory, however much the child prints
        for data in iter(lambda: p.stdout.read1(65536), b""):
            buf.extend(data)
            if capture == "full":
                if len(buf) > STRUCT_MAX and not overflow[0]:
                    overflow[0] = True
                    kill_group(p.pid, grace=0.5)
                if overflow[0]:
                    del buf[:]
            elif len(buf) > OUT_MAX:
                dropped[0] += len(buf) - OUT_MAX
                del buf[:len(buf) - OUT_MAX]

    def feed():
        with contextlib.suppress(OSError):
            if stdin:
                p.stdin.write(stdin.encode())
            p.stdin.close()
    reader = threading.Thread(target=read, daemon=True)
    reader.start()
    threading.Thread(target=feed, daemon=True).start()
    timed_out = False
    try:
        try:
            p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            kill_group(p.pid)
            p.wait()
        reader.join(2)
        if reader.is_alive():  # the command exited but something it started still holds the pipe
            kill_group(p.pid, grace=1)
            reader.join(2)
    except BaseException:
        kill_group(p.pid, grace=0.5)  # never leave an untracked process behind
        p.wait()
        raise
    finally:
        with LIVE_LOCK:
            LIVE.discard(p.pid)
        if token is not None:
            with token.lock:
                token.pgids.discard(p.pid)
        for f in (pidfile, pidfile and pidfile + ".tmp"):
            if f:
                with contextlib.suppress(FileNotFoundError):
                    os.remove(f)
    if overflow[0]:
        raise OutputTooLarge(f"{args[0]}: structured output exceeded {STRUCT_MAX} bytes")
    out = bytes(buf).decode(errors="replace")
    if dropped[0]:
        out = f"[{dropped[0]} earlier bytes of output dropped]\n" + out
    if timed_out:
        return 124, out + f"\n[timeout after {timeout}s]"
    return p.returncode, out


def run_agent(agent_cfg, prompt, cwd, timeout, pidfile=None, capture="tail", token=None):
    """cmd may contain "{prompt}"; otherwise the prompt goes to stdin."""
    cmd, env = agent_cfg["cmd"], agent_cfg.get("env")
    timeout = agent_cfg.get("timeout") or timeout  # per-agent override
    try:
        if any("{prompt}" in c for c in cmd):
            return sh([c.replace("{prompt}", prompt) for c in cmd], cwd, timeout, env=env, pidfile=pidfile,
                      capture=capture, token=token)
        return sh(cmd, cwd, timeout, stdin=prompt, env=env, pidfile=pidfile, capture=capture, token=token)
    except OSError as e:  # not installed / not on PATH / not executable: a failed attempt, never a coordinator crash
        return 127, f"cannot start agent `{cmd[0]}`: {e}"


# ---- failure classification (F04) ----
# Order matters: the first match wins. Unknown errors stay "nonzero" and are never guessed as quota/auth.
PATTERNS = [
    ("quota_auth", r"rate.?limit|quota|insufficient_quota|exceeded your|usage limit|unauthori[sz]ed|not (signed|logged) in|"
                   r"authentication (failed|error|required)|invalid api key|please (log ?in|sign in)|\b401\b"),
    ("permission", r"permission denied|not permitted|operation not allowed|requires approval|needs? approval|"
                   r"blocked by (policy|sandbox)|command (was )?(rejected|denied|not allowed)"),
    ("network", r"econnreset|etimedout|enotfound|eai_again|network (error|is unreachable)|connection (refused|reset)|"
                r"temporarily unavailable|\b50[234]\b|overloaded"),
    ("resource", r"out of memory|enomem|cannot allocate memory|no space left on device"),
]
AGENT_DOWN = {"quota_auth", "permission", "network", "timeout", "spawn_failed", "nonzero", "no_change",
              "readonly_violation", "crash"}  # categories where trying another AI is sensible


def classify(rc, out):
    """None for success; otherwise a failure category. Output evidence is kept separately by callers."""
    text = (out or "")[-4000:].lower()
    if rc == 0:
        return None
    if rc == 124:
        return "timeout"
    if rc == 127 or "cannot start agent" in text:
        return "spawn_failed"
    if rc in (-9, 137):
        return "resource"  # SIGKILL from outside: most often the OOM killer
    for cat, pat in PATTERNS:
        if re.search(pat, text):
            return cat
    return "nonzero"


def explain_rc0(out):
    """Why an agent that exited 0 produced nothing: report a recognisable cause if present."""
    text = (out or "")[-4000:].lower()
    for cat, pat in PATTERNS:
        if re.search(pat, text):
            return cat
    return None


# ---- logs (section 4) ----
SECRET_PATTERNS = [
    (re.compile(r"(sk-[a-z0-9_-]{16,}|ghp_[a-z0-9]{20,}|github_pat_\w{20,}|akia[0-9a-z]{16}|xox[abpr]-[\w-]{10,}|"
                r"aiza[0-9a-z_-]{30,})", re.I), "***"),
    (re.compile(r"(?i)((?:api[_-]?key|token|secret|password|passwd|authorization)\s*[=:]\s*(?:bearer\s+)?)\S+"),
     r"\1***"),
]
LOG_MAX = 256 * 1024


def redact(text):
    for pat, rep in SECRET_PATTERNS:
        text = pat.sub(rep, text)
    return text


def save_log(root, name, text):
    d = os.path.join(root, "logs")
    os.makedirs(d, exist_ok=True)
    text = redact(text or "")
    if len(text) > LOG_MAX:
        text = f"[truncated {len(text) - LOG_MAX} chars]\n" + text[-LOG_MAX:]
    path = os.path.join(d, name + ".log")
    with open(path + ".tmp", "w") as f:
        f.write(text)
    os.replace(path + ".tmp", path)
    return path


GIT_TIMEOUT = 300
BOT = ["-c", "user.name=orca-lite", "-c", "user.email=orca-lite@localhost"]


def _cgroup_free_mb(root="/sys/fs/cgroup", self_cgroup="/proc/self/cgroup"):
    """cgroup v2: the tightest (limit - usage) over this cgroup AND all its ancestors (N06). None if no limit."""
    try:
        rel = next(line.split("::", 1)[1].strip() for line in open(self_cgroup) if line.startswith("0::"))
    except (OSError, StopIteration):
        return None
    best, parts = None, [p for p in rel.strip("/").split("/") if p]
    for i in range(len(parts), -1, -1):
        d = os.path.join(root, *parts[:i])
        try:
            limit = open(os.path.join(d, "memory.max")).read().strip()
            if limit != "max":
                free = (int(limit) - int(open(os.path.join(d, "memory.current")).read())) // (1024 * 1024)
                best = free if best is None else min(best, free)
        except (OSError, ValueError):
            continue
    return best


def mem_free_mb(meminfo="/proc/meminfo", cgroup=_cgroup_free_mb):
    """Usable memory in MB: MemAvailable, capped by a cgroup limit if any. None if it cannot be read (R05)."""
    free = None
    try:
        with open(meminfo) as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    free = int(line.split()[1]) // 1024
    except OSError:
        pass
    cg = cgroup()
    if cg is not None:
        free = cg if free is None else min(free, cg)
    return free


def _owner_alive(owner):
    try:
        pid, start = owner.split()
        return _start_time(int(pid)) == start
    except (AttributeError, ValueError):
        return False


class Admission:
    """Machine-wide admission for heavy work (AI calls, setup+verify). A flock-protected ledger shared by every
    orca-lite on the machine (all runs) holds the in-flight reservations (R05):
    - each admitted start reserves need_mb until it is released, its owner process dies, or warmup_s passes
      (by then its real usage shows up in MemAvailable: no double counting, no reservation deadlock);
    - unreadable memory -> conservative: one heavy job machine-wide at a time;
    - starts are also spaced by spacing_s."""

    def __init__(self, path, min_free_mb, need_mb, spacing_s=10, warmup_s=120, mem=mem_free_mb, clock=time.time,
                 owner=None):
        self.path, self.min_free, self.need, self.spacing, self.warmup = path, min_free_mb, need_mb, spacing_s, warmup_s
        self.mem, self.clock = mem, clock
        self.owner = owner or f"{os.getpid()} {_start_time(os.getpid())}"

    @contextlib.contextmanager
    def _ledger(self):
        import json
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        with open(self.path, "a+") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            f.seek(0)
            try:
                led = json.loads(f.read() or "{}")
            except ValueError:
                led = {}
            led.setdefault("holds", {})
            now = self.clock()
            # N04: a hold disappears only on release or owner death; warmup only decides whether it still COUNTS
            led["holds"] = {k: h for k, h in led["holds"].items() if _owner_alive(h["owner"])}
            yield led, now
            f.seek(0)
            f.truncate()
            f.write(json.dumps(led))

    def __call__(self, token=""):
        """-> (admitted, reason)."""
        with self._ledger() as (led, now):
            if now - led.get("last", 0) < self.spacing:
                return False, f"spacing: last heavy start {now - led.get('last', 0):.0f}s ago (<{self.spacing}s)"
            reserved = sum(h["mb"] for h in led["holds"].values() if now - h["t"] < self.warmup)
            free = self.mem()
            if free is None:
                if led["holds"]:  # N04: ANY live hold, however old, blocks
                    return False, "memory size unreadable: one heavy job at a time"
            elif free - reserved < self.min_free + self.need:
                return False, (f"MemAvailable {free}MB - in-flight {reserved}MB < reserve {self.min_free}MB "
                               f"+ need {self.need}MB")
            led["last"] = now
            led["holds"][f"{self.owner}|{token}"] = {"mb": self.need, "owner": self.owner, "t": now}
            return True, ""

    def release(self, token=""):
        with self._ledger() as (led, _):
            led["holds"].pop(f"{self.owner}|{token}", None)


class RunLock:
    """One coordinator per run. flock is released by the kernel when the holder dies, so the watchdog can probe it."""

    def __init__(self, path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self.f = open(path, "a")

    def try_acquire(self):
        try:
            fcntl.flock(self.f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except BlockingIOError:
            return False

    def release(self):
        try:
            fcntl.flock(self.f, fcntl.LOCK_UN)
        finally:
            self.close()

    def close(self):
        """Also releases the lock (closing the fd drops a flock). Every RunLock is closed: no fd leak in loops."""
        self.f.close()


READONLY_CACHE_DIRS = {"__pycache__", ".pytest_cache", ".mypy_cache", ".ruff_cache", ".cache", ".gradle"}  # R08


def state_root(repo):
    """Where orca-lite keeps everything for this repo: state.db, locks, run dirs, worktrees, logs, reports.
    Outside the project by default, so `git clean -fdx` / `rm -rf .orca-lite` in the project (by a person, a build
    tool or an AI) cannot destroy a run. One dir per repo: <name>-<hash of its real path>. The choice is pinned on
    first use in <git dir>/orca-lite-state (untouched by git clean), so the CLI, the cron watchdog and resumed
    coordinators always agree even if their environments differ. Legacy projects that already have
    <repo>/.orca-lite/state.db keep using it. ORCA_LITE_HOME overrides the base for repos not yet pinned."""
    import hashlib
    repo = os.path.realpath(repo)
    gdir = subprocess.run(["git", "rev-parse", "--absolute-git-dir"], cwd=repo, capture_output=True, text=True).stdout.strip()
    pin = os.path.join(gdir, "orca-lite-state") if gdir and os.path.isdir(gdir) else None  # worktrees: .git is a file
    if pin and os.path.isfile(pin):
        root = open(pin).read().strip()
        if root:
            os.makedirs(root, exist_ok=True)
            return root
    legacy = os.path.join(repo, ".orca-lite")
    if os.path.isfile(os.path.join(legacy, "state.db")):
        root = legacy
    else:
        base = os.environ.get("ORCA_LITE_HOME") or os.path.expanduser("~/.local/state/orca-lite")
        root = os.path.join(base, f"{os.path.basename(repo) or 'repo'}-{hashlib.sha1(repo.encode()).hexdigest()[:12]}")
    os.makedirs(root, exist_ok=True)
    if root != legacy:
        marker = os.path.join(root, "REPO")
        if not os.path.exists(marker):
            with open(marker, "w") as f:
                f.write(repo + "\n")
    if pin:
        tmp = f"{pin}.{os.getpid()}.{threading.get_ident()}"
        with open(tmp, "w") as f:
            f.write(root + "\n")
        os.replace(tmp, pin)
    return root


class Git:
    def __init__(self, repo, verify=None, verify_timeout=1800, setup=None):
        self.repo = os.path.abspath(repo)
        self.verify, self.verify_timeout, self.setup_cmd = verify, verify_timeout, setup
        self.lock = threading.Lock()  # serializes ref-changing git calls

    def g(self, *a, cwd=None, token=None):
        rc, out = sh(["git", *a], cwd or self.repo, GIT_TIMEOUT, capture="full", token=token)  # S04: output is data
        if rc:
            raise RuntimeError(f"git {' '.join(a)}: {out.strip()[-500:]}")
        return out.strip()

    def pid(self, name):
        return os.path.join(self.root, "pids", name)

    def init(self, rid):
        self.rid = rid
        self.root = os.path.join(state_root(self.repo), rid)
        self.integ_branch = f"orca-lite/{rid}"
        self.integ = os.path.join(self.root, "integ")
        if os.path.realpath(self.root).startswith(os.path.realpath(self.repo) + os.sep):  # legacy in-repo layout
            excl = os.path.join(self.g("rev-parse", "--git-common-dir", cwd=self.repo), "info", "exclude")
            excl = excl if os.path.isabs(excl) else os.path.join(self.repo, excl)
            os.makedirs(os.path.dirname(excl), exist_ok=True)
            if ".orca-lite/" not in (open(excl).read() if os.path.exists(excl) else ""):
                with open(excl, "a") as f:
                    f.write("\n.orca-lite/\n")
        kill_pidfiles(os.path.join(self.root, "pids"))  # caller holds this run's lock
        os.makedirs(self.root, exist_ok=True)
        kill_marked(run_marker(self.root))  # daemons that escaped the process groups of the previous instance
        os.environ[MARKER] = run_marker(self.root)  # every child from now on carries it
        reap_orphans(os.path.dirname(self.root), skip=rid)  # crashed runs nobody resumed
        self.g("worktree", "prune")
        if not os.path.isdir(self.integ):
            if sh(["git", "rev-parse", "--verify", self.integ_branch], self.repo, GIT_TIMEOUT)[0] == 0:
                self.g("worktree", "add", self.integ, self.integ_branch)
            else:
                self.g("worktree", "add", "-b", self.integ_branch, self.integ, self.g("rev-parse", "HEAD"))
        # a crash mid-merge leaves MERGE_HEAD / dirty files: the last commit is the only truth
        sh(["git", "merge", "--abort"], self.integ, GIT_TIMEOUT)
        self.g("reset", "-q", "--hard", cwd=self.integ)
        self.g("clean", "-fdq", cwd=self.integ)
        self.base = self.g("merge-base", "HEAD", self.integ_branch)
        self.expected_tip = self.tip()
        for sub in ("wt", "scratch"):
            d = os.path.join(self.root, sub)
            for x in os.listdir(d) if os.path.isdir(d) else []:
                sh(["git", "worktree", "remove", "--force", os.path.join(d, x)], self.repo, GIT_TIMEOUT)

    PHASE_PIDS = {"planning": "planner", "reviewing": "reviewer", "merging": "merge-verify",
                  "final-verify": "final-verify"}

    def kill_phase(self, phase):
        """R04: kill the processes of an abandoned phase job (its pidfiles share a name prefix)."""
        d, prefix = os.path.join(self.root, "pids"), self.PHASE_PIDS.get(phase, phase)
        for name in os.listdir(d) if os.path.isdir(d) else []:
            if name.startswith(prefix):
                try:
                    pid, start = open(os.path.join(d, name)).read().split()
                    if _start_time(int(pid)) == start:
                        kill_group(int(pid))
                except (ValueError, OSError):
                    pass

    def tip(self):
        return self.g("rev-parse", self.integ_branch)

    def guard_integ(self):
        """Only orca-lite's own merges may move the integration branch; anything else (an AI running
        `git update-ref`/`git push .` from a worktree) is rolled back. Returns a description if it had to."""
        tip = self.tip()
        if tip == self.expected_tip:
            return None
        self.g("update-ref", f"refs/heads/{self.integ_branch}", self.expected_tip)
        self.g("reset", "-q", "--hard", self.expected_tip, cwd=self.integ)
        return f"integration branch was moved to {tip[:10]} outside orca-lite; restored {self.expected_tip[:10]}"

    def prepare(self, job):
        job.branch = f"orca-lite-task/{self.rid}/{job.task_id.split('.', 1)[1]}-{job.dispatch_id}"
        job.path = os.path.join(self.root, "wt", job.dispatch_id)
        job.base = self.expected_tip
        with self.lock:
            self.guard_integ()  # never branch a task off a ref an AI moved behind our back
            self.g("worktree", "add", "-b", job.branch, job.path, self.expected_tip)

    def commit(self, job, summary):
        """Returns whether anything changed. Never commits what setup created, nor caches (__pycache__ ...)."""
        self.g("add", "-A", cwd=job.path, token=job)  # a cancelled job starts no git process either
        staged = self.g("diff", "--cached", "--name-only", "-z", cwd=job.path, token=job).split("\0")
        caches = [p for p in staged if p and any(part in READONLY_CACHE_DIRS for part in p.split("/"))]
        setup_paths = [p for p in getattr(job, "setup_paths", []) if p] + caches
        if setup_paths:
            self.g("rm", "-r", "-q", "--cached", "--ignore-unmatch", "--", *setup_paths, cwd=job.path, token=job)
        if not sh(["git", "diff", "--cached", "--quiet"], job.path, GIT_TIMEOUT, token=job)[0]:
            return False
        with self.lock:
            self.g(*BOT, "commit", "-q", "-m", f"{job.task_id}: {summary[:60]}", cwd=job.path, token=job)
        return True

    def snapshot(self, path):
        """R08: what a read-only task must leave identical: HEAD, tracked changes, and the CONTENT of every untracked
        file (ignored files too: hashed up to 1 MB, larger ones by size+mtime)."""
        import hashlib
        files = {}
        dirty_tracked = self.g("diff", "--name-only", "-z", "HEAD", cwd=path).split("\0")  # already-modified files
        for flag in ([], ["--ignored"], None):
            names = dirty_tracked if flag is None else \
                self.g("ls-files", "--others", "--exclude-standard", *flag, "-z", cwd=path).split("\0")
            for rel in names:
                if not rel or rel in files or any(part in READONLY_CACHE_DIRS for part in rel.split("/")):
                    continue
                full = os.path.join(path, rel)
                try:
                    st = os.lstat(full)
                    if st.st_size <= 1 << 20 and not os.path.islink(full):
                        with open(full, "rb") as f:
                            files[rel] = hashlib.sha1(f.read()).hexdigest()
                    else:
                        files[rel] = (st.st_size, st.st_mtime_ns, os.path.islink(full) and os.readlink(full))
                except OSError:
                    files[rel] = None
        status = [e for e in self.g("status", "--porcelain", "-z", "--untracked-files=all", cwd=path).split("\0")
                  if e and not any(part in READONLY_CACHE_DIRS for part in e[3:].split("/"))]
        return self.g("rev-parse", "HEAD", cwd=path), status, files

    def setup(self, path, name="setup", token=None):
        """Fresh worktrees hold only tracked files; install/link untracked deps (node_modules, venv, .env)."""
        if not self.setup_cmd:
            return True, ""
        rc, out = sh(["sh", "-c", self.setup_cmd], path, self.verify_timeout, pidfile=self.pid(name), token=token)
        return rc == 0, f"setup `{self.setup_cmd}` failed (rc={rc}):\n{out[-2000:]}"

    def untracked(self, path):
        return self.g("ls-files", "--others", "--exclude-standard", "--directory", "-z", cwd=path).split("\0")

    def check(self, path, name="verify", token=None):
        if not self.verify:
            return True, ""
        rc, out = sh(["sh", "-c", self.verify], path, self.verify_timeout, pidfile=self.pid(name), token=token)
        return rc == 0, f"verify `{self.verify}` failed (rc={rc}):\n{out[-3000:]}"

    def verify_commit(self, sha, name, token=None):
        """R01: verify exactly `sha` in a pristine detached checkout (+ setup). The test command may not modify
        tracked files: otherwise what passed would not be what is delivered. Runs WITHOUT the git lock (R02)."""
        if not self.verify:
            return True, ""
        path = os.path.join(self.root, "scratch", name)
        with self.lock:
            sh(["git", "worktree", "remove", "--force", path], self.repo, GIT_TIMEOUT)
            self.g("worktree", "add", "--detach", path, sha)
        try:
            ok, err = self.setup(path, f"{name}-setup", token)
            if not ok:
                return False, err
            ok, err = self.check(path, name, token)
            if ok:
                dirty = "\n".join(  # caches a test run regenerates are not "source changed by verify"
                    ln for ln in self.g("status", "--porcelain", "--untracked-files=no", cwd=path).splitlines()
                    if not any(part in READONLY_CACHE_DIRS for part in ln[3:].split("/")))
                if dirty or self.g("rev-parse", "HEAD", cwd=path) != sha:
                    return False, ("verify modified tracked files, so its result does not describe the commit:\n"
                                   + (dirty or "HEAD moved")[:800])
            return ok, err
        finally:
            with self.lock:
                sh(["git", "worktree", "remove", "--force", path], self.repo, GIT_TIMEOUT)

    def merge(self, job):
        """Build the merge commit WITHOUT moving the branch, verify that exact commit, then move the branch with
        compare-and-swap. The branch (and its dispatch trailer) therefore only ever holds verified merges, which
        crash recovery relies on. Returns (ok, err, verified_sha_or_None)."""
        with self.lock:
            moved = self.guard_integ()
            before = self.expected_tip
            rc, out = sh(["git", *BOT, "merge", "--no-ff", "--no-commit", job.branch], self.integ, GIT_TIMEOUT)
            if rc:
                sh(["git", "merge", "--abort"], self.integ, GIT_TIMEOUT)
                return False, f"merge conflict with integration branch:\n{out[-1500:]}", None
            if sh(["git", "rev-parse", "-q", "--verify", "MERGE_HEAD"], self.integ, GIT_TIMEOUT)[0]:
                return True, moved or "", None  # nothing new to merge
            tree = self.g("write-tree", cwd=self.integ)
            sh(["git", "merge", "--abort"], self.integ, GIT_TIMEOUT)
            commit = self.g(*BOT, "commit-tree", tree, "-p", before, "-p", self.g("rev-parse", job.branch),
                            "-m", f"merge {job.task_id}\n\norca-lite-dispatch: {job.dispatch_id}")
        if getattr(job, "cancelled", False):  # S03
            return False, "merge abandoned at its deadline", None
        ok, err = self.verify_commit(commit, f"merge-verify-{job.dispatch_id}", job)
        if not ok:
            return False, "after merging with other tasks, " + err, None
        with self.lock:
            if getattr(job, "cancelled", False):  # R04: abandoned at its deadline: never move the branch late
                return False, "merge abandoned at its deadline", None
            rc, out = sh(["git", "update-ref", f"refs/heads/{self.integ_branch}", commit, before], self.repo, GIT_TIMEOUT)
            if rc:
                return False, f"integration branch moved during verify: {out.strip()[-200:]}", None
            self.g("reset", "-q", "--hard", commit, cwd=self.integ)
            self.expected_tip = commit
        return True, moved or "", commit if self.verify else None

    def final_verify(self, token=None):
        """Verify the exact commit that will be delivered. -> (ok, err, sha)."""
        with self.lock:
            self.guard_integ()
            sha = self.tip()
        ok, err = self.verify_commit(sha, f"final-verify-{uuid.uuid4().hex[:8]}", token)
        return ok, err, sha

    def merged_dispatches(self):
        log = self.g("log", "--format=%B", f"{self.base}..{self.integ_branch}")
        return set(re.findall(r"^orca-lite-dispatch: (\w+)$", log, re.M))

    def salvage(self, job, why):
        """0.3.0: before a failed attempt's worktree goes, keep EVERYTHING it held (committed or not, minus ignored
        files) as refs/orca-lite/failed/<rid>/<task>-<dispatch>. Uses a throwaway index, so the worktree itself is not
        touched. Nothing is kept when the attempt changed nothing. Never raises: salvage must not break cleanup."""
        if not job.path or not os.path.isdir(job.path):
            return None
        idx = os.path.join(self.root, f"salvage-{job.dispatch_id}.idx")
        env = {**os.environ, "GIT_INDEX_FILE": idx}
        try:
            run = lambda *a: sh(["git", *a], job.path, GIT_TIMEOUT, env=env, capture="full")  # noqa: E731
            if run("read-tree", "HEAD")[0] or run("add", "-A")[0]:
                return None
            rc, tree = run("write-tree")
            base = sh(["git", "rev-parse", f"{job.base}^{{tree}}"], self.repo, GIT_TIMEOUT, capture="full")[1].strip()
            if rc or tree.strip() == base:
                return None
            msg = f"orca-lite salvage {job.task_id} ({job.agent}) dispatch {job.dispatch_id}: {why}"[:500]
            rc, sha = sh(["git", *BOT, "commit-tree", tree.strip(), "-p", "HEAD", "-m", msg], job.path, GIT_TIMEOUT,
                         env=env, capture="full")
            if rc:
                return None
            ref = f"refs/orca-lite/failed/{self.rid}/{job.task_id.split('.', 1)[1]}-{job.dispatch_id}"
            return ref if not sh(["git", "update-ref", ref, sha.strip()], self.repo, GIT_TIMEOUT)[0] else None
        except Exception:  # noqa: BLE001
            return None
        finally:
            with contextlib.suppress(OSError):
                os.remove(idx)

    def cleanup(self, job, salvage=None):
        """salvage: reason text when the attempt failed or went stale; its work is kept as a ref first."""
        if not job.path:
            return
        if salvage:  # own throwaway index + a unique ref: needs no git lock
            self.salvage(job, salvage)
        with self.lock:
            sh(["git", "worktree", "remove", "--force", job.path], self.repo, GIT_TIMEOUT)
            sh(["git", "branch", "-D", job.branch], self.repo, GIT_TIMEOUT)

    @contextlib.contextmanager
    def scratch(self, name):
        """Detached throwaway checkout of the integration tip: planner/reviewer can't touch the real branch."""
        path = os.path.join(self.root, "scratch", name)
        with self.lock:
            self.guard_integ()
            tip = self.tip()
            sh(["git", "worktree", "remove", "--force", path], self.repo, GIT_TIMEOUT)
            self.g("worktree", "add", "--detach", path, tip)
        try:
            yield path
        finally:
            with self.lock:
                sh(["git", "worktree", "remove", "--force", path], self.repo, GIT_TIMEOUT)
                self.guard_integ()

    def summary(self):
        log = self.g("log", "--oneline", f"{self.base}..{self.integ_branch}")
        stat = self.g("diff", "--stat", self.base, self.integ_branch)
        return f"Commits:\n{log}\n\nDiffstat:\n{stat}"


class Threads:
    def __init__(self, agents, git, timeout, workers=8, require_changes=True):
        self.agents, self.git, self.timeout, self.require_changes = agents, git, timeout, require_changes
        self.pool = ThreadPoolExecutor(workers)
        self.futs = []

    def submit(self, job):
        self.futs.append(self.pool.submit(self._work, job))

    def _work(self, job):
        fail = lambda err, kind, summary="": Outcome(job.dispatch_id, False, err, summary, job, kind)  # noqa: E731
        cancelled = lambda: getattr(job, "cancelled", False)  # noqa: E731 - S03: set by the coordinator's deadline
        try:
            ok, err = self.git.setup(job.path, f"{job.dispatch_id}-setup", job)
            if cancelled():
                return fail("cancelled at its deadline (after setup)", "timeout")
            if not ok:
                return fail(err, "setup")
            job.setup_paths = self.git.untracked(job.path) if self.git.setup_cmd else []
            before = self.git.snapshot(job.path) if job.readonly else None
            rc, out = run_agent(self.agents[job.agent], job.prompt, job.path, self.timeout,
                                self.git.pid(job.dispatch_id), token=job)
            save_log(self.git.root, job.dispatch_id, out)
            summary = out.strip()[-600:]
            if cancelled():
                return fail("cancelled at its deadline (agent finished too late)", "timeout", summary)
            cat = classify(rc, out)
            if cat:
                return fail(f"agent {job.agent} failed [{cat}] rc={rc}:\n{out[-2000:]}", cat, summary)
            if job.readonly:  # F07: nothing may change, nothing is committed or merged
                after = self.git.snapshot(job.path)
                if after != before:
                    changed = sorted(k for k in set(before[2]) | set(after[2]) if before[2].get(k) != after[2].get(k))
                    return fail(f"read-only task changed the worktree (HEAD {before[0][:8]}->{after[0][:8]}, "
                                f"status {after[1][:10]!r}, files {changed[:10]})", "readonly_violation", summary)
                return Outcome(job.dispatch_id, True, "", summary, job)
            changed = self.git.commit(job, summary.splitlines()[-1] if summary else "work")
            if not changed and self.require_changes:  # e.g. refused a command / not signed in, but exited 0
                why = explain_rc0(out)
                return fail(f"agent {job.agent} made no file changes" + (f" (looks like: {why})" if why else "")
                            + f". Output:\n{out[-1500:]}", "no_change", summary)
            if cancelled():
                return fail("cancelled at its deadline (before verify)", "timeout", summary)
            ok, err = self.git.check(job.path, f"{job.dispatch_id}-verify", job)
            if not ok:
                return fail(err, "verify", summary)
            return Outcome(job.dispatch_id, True, "", summary, job)
        except Exception as e:  # noqa: BLE001 - any crash is a failed attempt
            return fail(f"worker crashed: {e}", "crash")

    def poll(self):
        done = [f for f in self.futs if f.done()]
        self.futs = [f for f in self.futs if not f.done()]
        return [f.result() for f in done]


PLAN_PROMPT = """You are the planner of an automated multi-AI coding system working in this repository.
Break the GOAL into concrete, independently verifiable tasks. Tasks run in parallel in separate git worktrees
and get merged, so split along file/module boundaries and use deps for real ordering needs. Prefer 2-8 tasks.
Set "readonly": true only for tasks that must not change files (pure analysis).
Available agents: {agents}.
GOAL:
{goal}

Reply with ONLY a JSON object:
{{"tasks": [{{"id": "short_id", "title": "...", "spec": "precise instructions incl. files and acceptance", "deps": [], "agent": "{default}"}}]}}"""

REVIEW_PROMPT = """You are the final reviewer of an automated multi-AI coding run. The current directory holds the integrated result.
Inspect the code (read files, run tests if useful) and decide if the GOAL is fully met. Do not modify anything.
GOAL:
{goal}

TASKS DONE:
{tasks}

{summary}

Reply with ONLY a JSON object. If complete: {{"done": true}}
Otherwise list fix-up tasks (ids must be new; deps may reference them or done task ids):
{{"done": false, "tasks": [{{"id": "...", "title": "...", "spec": "...", "deps": [], "agent": "{default}"}}]}}"""


def check_candidates(out, prompt, check):
    """Try the JSON objects in the output from last to first; the first that passes `check` is the answer.
    Some CLIs echo the whole conversation, so the prompt's own example JSON comes back too. When the prompt WAS echoed
    (its opening text is in the output), an object identical to a prompt example only counts if it appears MORE often
    than the echo explains -- e.g. {"done": true} echoed once and answered once. Without an echo it is a normal answer.
    Never mistake a bare echo for a plan or a "done" verdict."""
    key = lambda x: json.dumps(x, sort_keys=True)  # noqa: E731
    in_prompt = {}
    for x in json_candidates(prompt):
        in_prompt[key(x)] = in_prompt.get(key(x), 0) + 1
    cands = json_candidates(out)  # same (tail) window for detection and answers
    seen = {}
    for x in cands:
        seen[key(x)] = seen.get(key(x), 0) + 1
    # echoed = EVERY example of our prompt came back. Compared as parsed JSON, so re-indented, re-wrapped or
    # prefixed echoes are still recognised; a plain answer never reproduces all examples (e.g. the fix-task one).
    alnum = lambda t: re.sub(r"[^0-9A-Za-z]", "", t)  # noqa: E731  (immune to wrapping / line prefixes / re-indenting)
    opening = alnum(prompt.splitlines()[0])[:80] if prompt.strip() else ""
    echoed = (bool(in_prompt) and all(k in seen for k in in_prompt)) or (bool(opening) and opening in alnum(out[-SCAN_MAX:]))
    last = PlanError("no JSON object found in agent output")
    for cand in reversed(cands):
        k = key(cand)
        if echoed and k in in_prompt and seen[k] <= in_prompt[k]:
            continue  # only the echoed example, never actually answered
        try:
            return check(cand)
        except PlanError as e:
            last = e
    raise last


class BrainError(Exception):
    def __init__(self, category, detail):
        super().__init__(f"[{category}] {detail}")
        self.category, self.detail = category, detail


class Brain:
    """One attempt per call. Retry budget, agent choice and fallback live in the coordinator (persisted)."""

    def __init__(self, agents, worker_default, git, timeout, planner_timeout=None, reviewer_timeout=None):
        self.agents, self.worker, self.git, self.timeout = agents, worker_default, git, timeout
        self.timeouts = {"planner": planner_timeout or timeout, "reviewer": reviewer_timeout or timeout}

    def _call(self, role, agent, prompt, check, token=None):
        attempt = f"{role}-{uuid.uuid4().hex[:8]}"  # N05: an abandoned attempt can never touch the next one's dir
        with self.git.scratch(attempt) as cwd:
            try:
                rc, out = run_agent(self.agents[agent], prompt, cwd, self.timeouts.get(role, self.timeout),
                                    self.git.pid(attempt), capture="full", token=token)  # S04: whole JSON
            except OutputTooLarge as e:
                raise BrainError("bad_output", f"{agent}: {e}") from None
        save_log(self.git.root, f"{role}-{agent}-{time.time_ns()}", out)  # never overwrite a previous attempt
        cat = classify(rc, out)
        if cat:
            raise BrainError(cat, f"{agent} rc={rc}: {out.strip()[-300:]}")
        try:
            return check_candidates(out, prompt, check)
        except PlanError as e:
            # R09: exit 0 + no usable JSON + an explicit refusal (quota/auth/permission...) is that refusal,
            # not a formatting slip; without such evidence it stays bad_output (same AI retries)
            why = explain_rc0(out)
            raise BrainError(why or "bad_output", f"{agent}: {e}" + (f" (output says: {why})" if why else "")) from None

    @staticmethod
    def _feedback(feedback):
        return f"\n\nThe previous attempt failed ({feedback[:300]}). Reply with valid JSON only." if feedback else ""

    def plan(self, goal, agent, feedback="", token=None):
        def check(v):
            validate(v.get("tasks"), self.agents, self.worker)
            return v["tasks"]
        prompt = PLAN_PROMPT.format(goal=goal, agents=", ".join(self.agents), default=self.worker)
        if self.git.verify:
            prompt += (f"\n\nIMPORTANT: every task is merged only if `{self.git.verify}` passes on the merged code. "
                       "A task that uses, imports or tests code written by another task MUST list that task in "
                       "its deps (e.g. tests depend on the code they test). Plan so that the command can pass "
                       "after each task is merged.")
        return self._call("planner", agent, prompt + self._feedback(feedback), check, token)

    def review(self, goal, tasks, summary, agent, feedback="", token=None):
        """-> ("done", None) | ("fix", tasks); raises BrainError. An unusable review is never "done"."""
        known = {t["id"].split(".", 1)[1] for t in tasks}

        def check(v):
            if v.get("done") is True:
                return ("done", None)
            if v.get("done") is not False:
                raise PlanError('"done" must be true or false')
            validate(v.get("tasks"), self.agents, self.worker, known)
            return ("fix", v["tasks"])
        lines = "\n".join(f"- {t['id'].split('.', 1)[1]}: {t['title']} -> {t['result'] or ''}"[:400] for t in tasks)
        prompt = REVIEW_PROMPT.format(goal=goal, tasks=lines, summary=summary, default=self.worker)
        return self._call("reviewer", agent, prompt + self._feedback(feedback), check, token)
