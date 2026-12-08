"""Quick-sim finding: `orca-lite stop` on a run whose coordinator already died left its agents running
(they were only reaped by the next cron watchdog, or never without cron)."""
import os
import signal
import subprocess
import time

from orca_lite.cli import main
from orca_lite.runtime import RunLock, _start_time, state_root
from orca_lite.store import Store
from test_recovery import make_repo


def _agent(run_dir):
    p = subprocess.Popen(["sleep", "60"], start_new_session=True)
    os.makedirs(os.path.join(run_dir, "pids"), exist_ok=True)
    open(os.path.join(run_dir, "pids", "d1"), "w").write(f"{p.pid} {_start_time(p.pid)}")
    return p


def _gone(p, t=5):
    end = time.time() + t
    while time.time() < end:
        if p.poll() is not None:
            return True
        time.sleep(0.05)
    return False


def test_stop_kills_orphan_agents_of_a_dead_coordinator(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(state_root(repo), "state.db"))
    rid = store.create_run("g")
    p = _agent(os.path.join(state_root(repo), rid))  # coordinator is dead: nobody holds the run lock
    try:
        main(["--repo", repo, "stop", rid])
        assert store.run(rid)["status"] == "stopped"
        assert _gone(p), "orphan agent still running after stop"
    finally:
        if p.poll() is None:
            os.killpg(p.pid, signal.SIGKILL)


def test_stop_never_touches_agents_of_a_live_coordinator(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(state_root(repo), "state.db"))
    rid = store.create_run("g")
    rd = os.path.join(state_root(repo), rid)
    held = RunLock(os.path.join(rd, "lock"))
    assert held.try_acquire()  # a live coordinator owns the run (it kills its own agents on SIGTERM)
    p = _agent(rd)
    try:
        main(["--repo", repo, "stop", rid])
        assert not _gone(p, 0.5)
    finally:
        held.close()
        os.killpg(p.pid, signal.SIGKILL)
