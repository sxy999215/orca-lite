"""SQLite state: runs, tasks, dispatches. Strict lifecycle + dispatch_id fencing (from Orca's transitionLifecycle)."""
import json
import os
import sqlite3
import time
import uuid

TASK_EDGES = {
    "pending": {"ready", "failed"},
    "ready": {"running"},
    "running": {"ready", "completed", "failed"},
    "completed": set(),
    "failed": set(),
}
DISPATCH_EDGES = {"running": {"succeeded", "failed", "abandoned"}}
TERMINAL = {"completed", "failed"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs(
  id TEXT PRIMARY KEY, goal TEXT NOT NULL, status TEXT NOT NULL,
  review_round INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL,
  reason TEXT, resumes INTEGER NOT NULL DEFAULT 0, notified INTEGER NOT NULL DEFAULT 0,
  heartbeat REAL, owner TEXT,
  instance TEXT, phase TEXT, phase_started REAL, phase_deadline REAL,
  recovery_id TEXT, recovery_deadline REAL,
  plan_attempts INTEGER NOT NULL DEFAULT 0, review_attempts INTEGER NOT NULL DEFAULT 0,
  brain_agent TEXT, brain_feedback TEXT, resource_wait_since REAL,
  verified_sha TEXT, untested INTEGER NOT NULL DEFAULT 0, terminal_seq INTEGER NOT NULL DEFAULT 0,
  config_sha TEXT);
CREATE TABLE IF NOT EXISTS tasks(
  id TEXT PRIMARY KEY, run_id TEXT NOT NULL, title TEXT NOT NULL, spec TEXT NOT NULL,
  agent TEXT NOT NULL, deps TEXT NOT NULL, status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0, current_dispatch TEXT,
  last_error TEXT, result TEXT, seq INTEGER NOT NULL, readonly INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS dispatches(
  id TEXT PRIMARY KEY, task_id TEXT NOT NULL, attempt INTEGER NOT NULL,
  status TEXT NOT NULL, started_at REAL NOT NULL, ended_at REAL, error TEXT);
CREATE UNIQUE INDEX IF NOT EXISTS one_running_dispatch
  ON dispatches(task_id) WHERE status = 'running';
CREATE TRIGGER IF NOT EXISTS terminal_is_final BEFORE UPDATE OF status ON runs
  WHEN OLD.status IN ('completed', 'failed') AND NEW.status != OLD.status
  BEGIN SELECT RAISE(ABORT, 'run is terminal'); END;
CREATE TABLE IF NOT EXISTS events(
  id INTEGER PRIMARY KEY, ts REAL NOT NULL, run_id TEXT NOT NULL, task_id TEXT, dispatch_id TEXT,
  phase TEXT, agent TEXT, attempt INTEGER, kind TEXT NOT NULL, detail TEXT);
CREATE INDEX IF NOT EXISTS events_run ON events(run_id, id);
CREATE TABLE IF NOT EXISTS notifications(
  id TEXT PRIMARY KEY, run_id TEXT NOT NULL, status TEXT NOT NULL, state TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT, next_at REAL NOT NULL, created_at REAL NOT NULL);
"""
MIGRATIONS = [
    ("runs", "reason", "TEXT"), ("runs", "resumes", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "notified", "INTEGER NOT NULL DEFAULT 0"), ("runs", "heartbeat", "REAL"), ("runs", "owner", "TEXT"),
    ("tasks", "readonly", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "instance", "TEXT"), ("runs", "phase", "TEXT"), ("runs", "phase_started", "REAL"),
    ("runs", "phase_deadline", "REAL"), ("runs", "recovery_id", "TEXT"), ("runs", "recovery_deadline", "REAL"),
    ("runs", "plan_attempts", "INTEGER NOT NULL DEFAULT 0"), ("runs", "review_attempts", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "brain_agent", "TEXT"), ("runs", "brain_feedback", "TEXT"), ("runs", "resource_wait_since", "REAL"),
    ("runs", "verified_sha", "TEXT"), ("runs", "untested", "INTEGER NOT NULL DEFAULT 0"),
    ("runs", "terminal_seq", "INTEGER NOT NULL DEFAULT 0"), ("runs", "config_sha", "TEXT"),
]
NOTIFY_BACKOFF_MAX = 3600


class Conflict(Exception):
    """Illegal transition or stale (fenced) write."""


class Store:
    def __init__(self, path=":memory:"):
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        for table, col, decl in MIGRATIONS:  # databases created by older versions
            if col not in {r[1] for r in self.db.execute(f"PRAGMA table_info({table})")}:
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")

    def tx(self):
        return _Tx(self.db)

    # runs
    def create_run(self, goal):
        rid = uuid.uuid4().hex[:8]
        # 'planning' until the plan is stored: a crash mid-plan resumes into re-planning, never an empty success
        self.db.execute("INSERT INTO runs(id,goal,status,created_at) VALUES(?,?,?,?)",
                        (rid, goal, "planning", time.time()))
        return rid

    def run(self, rid):
        return self.db.execute("SELECT * FROM runs WHERE id=?", (rid,)).fetchone()

    def set_run(self, rid, **cols):
        sets = ", ".join(f"{k}=?" for k in cols)
        self.db.execute(f"UPDATE runs SET {sets} WHERE id=?", (*cols.values(), rid))

    # tasks
    def add_tasks(self, rid, tasks, **run_cols):
        """tasks: validated plan items; run_cols are set in the same transaction."""
        if run_cols.get("phase"):
            run_cols.setdefault("phase_deadline", None)  # N01: a new phase never inherits the old deadline
        with self.tx():
            if run_cols:
                self.set_run(rid, **run_cols)
            seq = self.db.execute("SELECT COALESCE(MAX(seq),0) FROM tasks WHERE run_id=?", (rid,)).fetchone()[0]
            for t in tasks:
                seq += 1
                self.db.execute(
                    "INSERT INTO tasks(id,run_id,title,spec,agent,deps,status,seq,readonly) VALUES(?,?,?,?,?,?,?,?,?)",
                    (t["id"], rid, t["title"], t["spec"], t["agent"], json.dumps(t["deps"]), "pending", seq,
                     int(bool(t.get("readonly")))))

    def tasks(self, rid, status=None):
        q, a = "SELECT * FROM tasks WHERE run_id=?", [rid]
        if status:
            q, a = q + " AND status=?", a + [status]
        return self.db.execute(q + " ORDER BY seq", a).fetchall()

    def task(self, tid):
        return self.db.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()

    def move_task(self, tid, frm, to, **cols):
        if to not in TASK_EDGES[frm]:
            raise Conflict(f"task {tid}: illegal {frm}->{to}")
        sets = ", ".join(["status=?"] + [f"{k}=?" for k in cols])
        cur = self.db.execute(f"UPDATE tasks SET {sets} WHERE id=? AND status=?", (to, *cols.values(), tid, frm))
        if cur.rowcount != 1:
            raise Conflict(f"task {tid}: not in {frm}")

    # dispatches
    def start_dispatch(self, tid):
        with self.tx():
            t = self.task(tid)
            status = self.run(t["run_id"])["status"]
            if status in TERMINAL or status == "stopped":  # T02: checked inside the dispatch's own transaction
                raise Conflict(f"run {t['run_id']} is {status}: no new dispatch")
            did = uuid.uuid4().hex[:10]
            self.db.execute("INSERT INTO dispatches VALUES(?,?,?,?,?,NULL,NULL)",
                            (did, tid, t["attempts"] + 1, "running", time.time()))
            self.move_task(tid, "ready", "running", attempts=t["attempts"] + 1, current_dispatch=did)
        return did

    def finish_dispatch(self, did, ok, error=None, result=None, max_attempts=3, next_agent=None):
        """Fenced settle: only the task's current running dispatch may settle it. Returns new task status."""
        with self.tx():
            d = self.db.execute("SELECT * FROM dispatches WHERE id=?", (did,)).fetchone()
            if d is None or d["status"] != "running":
                raise Conflict(f"dispatch {did}: stale")
            t = self.task(d["task_id"])
            if t["status"] != "running" or t["current_dispatch"] != did:
                raise Conflict(f"dispatch {did}: fenced out")
            self.db.execute("UPDATE dispatches SET status=?, ended_at=?, error=? WHERE id=? AND status='running'",
                            ("succeeded" if ok else "failed", time.time(), error, did))
            if ok:
                to = "completed"
                self.move_task(t["id"], "running", to, result=result, current_dispatch=None)
            else:
                to = "failed" if t["attempts"] >= max_attempts else "ready"
                self.move_task(t["id"], "running", to, last_error=error, current_dispatch=None,
                               agent=next_agent or t["agent"])
            return to

    def abandon_running(self, rid, merged=frozenset()):
        """Crash recovery. A dispatch already merged into git completes (git is the source of truth);
        other orphaned dispatches are abandoned without consuming attempt budget."""
        with self.tx():
            for t in self.tasks(rid, "running"):
                if t["current_dispatch"] in merged:
                    self.finish_dispatch(t["current_dispatch"], True, None, "(recovered after crash)")
                    continue
                self.db.execute("UPDATE dispatches SET status='abandoned', ended_at=? WHERE id=? AND status='running'",
                                (time.time(), t["current_dispatch"]))
                self.move_task(t["id"], "running", "ready", attempts=t["attempts"] - 1, current_dispatch=None)

    def running_dispatches(self, rid):
        return self.db.execute("SELECT COUNT(*) FROM tasks WHERE run_id=? AND status='running'", (rid,)).fetchone()[0]

    # observability
    def event(self, rid, kind, detail=None, task_id=None, dispatch_id=None, phase=None, agent=None, attempt=None):
        self.db.execute("INSERT INTO events(ts,run_id,task_id,dispatch_id,phase,agent,attempt,kind,detail) "
                        "VALUES(?,?,?,?,?,?,?,?,?)",
                        (time.time(), rid, task_id, dispatch_id, phase, agent, attempt, kind,
                         None if detail is None else str(detail)[:2000]))

    def events(self, rid, limit=20):
        return self.db.execute("SELECT * FROM events WHERE run_id=? ORDER BY id DESC LIMIT ?", (rid, limit)).fetchall()

    # terminal state + notification outbox (F08)
    def finish_run(self, rid, status, reason=None):
        """Terminal transition and its notification are one transaction: a crash can't lose the notification.
        The notification id is stable for this terminal state, so redelivery after a crash reuses it."""
        with self.tx():
            run = self.run(rid)
            if run["status"] in TERMINAL:
                return False  # N03: a finished run never changes again (and is never notified twice)
            seq = run["terminal_seq"] + 1
            self.set_run(rid, status=status, reason=reason, terminal_seq=seq, phase="done", phase_deadline=None)
            nid = f"{rid}-{status}-{seq}"
            self.db.execute("INSERT OR IGNORE INTO notifications(id,run_id,status,state,next_at,created_at) "
                            "VALUES(?,?,?,?,?,?)", (nid, rid, status, "pending", time.time(), time.time()))
            self.event(rid, "run_" + status, reason)
        return True

    def due_notifications(self, now):
        """Pending ones that are due, plus 'sending' ones whose sender died (lease expired)."""
        return self.db.execute("SELECT * FROM notifications WHERE state IN ('pending','sending') AND next_at<=? "
                               "ORDER BY created_at", (now,)).fetchall()

    def claim_notification(self, nid, now, lease=300):
        """R07: exactly one deliverer wins; a crash mid-send frees it again after `lease` (at-least-once)."""
        cur = self.db.execute("UPDATE notifications SET state='sending', next_at=? WHERE id=? "
                              "AND state IN ('pending','sending') AND next_at<=?", (now + lease, nid, now))
        return cur.rowcount == 1

    def notification_result(self, nid, ok, error=None, unconfigured=False, max_attempts=8, now=None):
        now = now or time.time()
        with self.tx():
            n = self.db.execute("SELECT * FROM notifications WHERE id=?", (nid,)).fetchone()
            if n is None or n["state"] not in ("pending", "sending"):
                return
            if unconfigured:
                state, attempts = "unconfigured", n["attempts"]
            elif ok:
                state, attempts = "sent", n["attempts"] + 1
            else:
                attempts = n["attempts"] + 1
                state = "failed" if attempts >= max_attempts else "pending"
            self.db.execute("UPDATE notifications SET state=?, attempts=?, last_error=?, next_at=? WHERE id=?",
                            (state, attempts, error, now + min(NOTIFY_BACKOFF_MAX, 60 * 2 ** attempts), nid))
            if state == "sent":
                self.set_run(n["run_id"], notified=1)

    def delivery(self, rid):
        n = self.db.execute("SELECT * FROM notifications WHERE run_id=? ORDER BY created_at DESC LIMIT 1",
                            (rid,)).fetchone()
        return n

    # recovery claims (F03)
    def claim_recovery(self, rid, max_resumes, ttl, now):
        """Atomically: re-read, refuse if a live claim exists, charge the budget, register a unique claim.
        Returns ('claimed', id) | ('pending', None) | ('exhausted', None) | ('not-live', None)."""
        with self.tx():
            run = self.run(rid)
            if run["status"] not in ("planning", "running"):
                return "not-live", None
            if run["recovery_id"] and (run["recovery_deadline"] or 0) > now:
                return "pending", None
            if run["resumes"] >= max_resumes:
                return "exhausted", None
            cid = uuid.uuid4().hex[:12]
            self.set_run(rid, resumes=run["resumes"] + 1, recovery_id=cid, recovery_deadline=now + ttl)
            self.event(rid, "recovery_claimed", f"claim {cid}, resume {run['resumes'] + 1}/{max_resumes}")
            return "claimed", cid

    def take_over(self, rid, instance, owner, recovery_id=None, now=None):
        """Called by a coordinator that already holds the run flock. A watchdog-spawned coordinator must present
        the current, unexpired claim; a manual resume needs none. Returns error text or None."""
        now = now or time.time()
        with self.tx():
            run = self.run(rid)
            if run["status"] in TERMINAL:  # finished means finished: resuming would re-review and re-notify
                return f"run {rid} is already {run['status']}; start a new run instead"
            if recovery_id is not None:
                if run["status"] not in ("planning", "running"):
                    return f"run is {run['status']}; a recovery claim cannot revive it"
                if run["recovery_id"] != recovery_id:
                    return f"recovery claim {recovery_id} is not current"
                if (run["recovery_deadline"] or 0) < now:
                    return f"recovery claim {recovery_id} expired"
            self.set_run(rid, instance=instance, owner=owner, heartbeat=now, recovery_id=None, recovery_deadline=None)
            if recovery_id is None and run["status"] not in ("planning", "running"):
                # a PERSON resumed a stopped/finished run: the only path that may revive it, decided here, atomically
                live = "running" if self.tasks(rid) else "planning"
                self.set_run(rid, status=live, reason=None)
            self.event(rid, "takeover", f"instance {instance}" + (f" via claim {recovery_id}" if recovery_id else
                                                                  " (manual)"))
        return None

    def stop_run(self, rid, reason):
        """A person's stop: never revived automatically, and any outstanding recovery claim becomes void (R03)."""
        with self.tx():
            if self.run(rid)["status"] in TERMINAL:
                return False
            self.set_run(rid, status="stopped", reason=reason, recovery_id=None, recovery_deadline=None)
            self.event(rid, "stopped", reason)
        return True

    def beat(self, rid, instance, now=None):
        """Heartbeat fenced by instance: returns the run row, or None if another instance took over."""
        cur = self.db.execute("UPDATE runs SET heartbeat=? WHERE id=? AND instance=?", (now or time.time(), rid, instance))
        return self.run(rid) if cur.rowcount == 1 else None


class _Tx:
    def __init__(self, db):
        self.db = db
        self.outer = False

    def __enter__(self):
        self.outer = not self.db.in_transaction
        if self.outer:
            self.db.execute("BEGIN IMMEDIATE")

    def __exit__(self, et, *_):
        if self.outer:
            self.db.execute("ROLLBACK" if et else "COMMIT")
