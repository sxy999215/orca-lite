"""Regression: interrupted/crashed runs must not leave agents writing to worktrees."""
import os
import threading
import time

from orca_lite.runtime import kill_all, kill_pidfiles, sh


def spawn(tmp_path, pidfile=None):
    res = {}
    # child shell spawns a grandchild: the whole group must die
    t = threading.Thread(target=lambda: res.update(r=sh(["sh", "-c", "sleep 60 & sleep 60"], str(tmp_path),
                                                         pidfile=pidfile)))
    t.start()
    return t, res


def wait_for(pred, timeout=5):
    end = time.time() + timeout
    while time.time() < end and not pred():
        time.sleep(0.02)
    return pred()


def test_kill_all_stops_agents(tmp_path):
    t, res = spawn(tmp_path)
    time.sleep(0.2)
    kill_all()
    t.join(5)
    assert not t.is_alive() and res["r"][0] in (-15, -9)


def test_pidfile_kill_after_crash(tmp_path):
    pids = tmp_path / "pids"
    t, res = spawn(tmp_path, str(pids / "d1"))
    assert wait_for(lambda: (pids / "d1").exists())
    kill_pidfiles(str(pids))
    t.join(5)
    assert not t.is_alive() and res["r"][0] in (-15, -9)
    assert not os.listdir(pids)


def test_pidfile_ignores_reused_pid(tmp_path):
    pids = tmp_path / "pids"
    t, res = spawn(tmp_path)
    time.sleep(0.2)
    from orca_lite.runtime import LIVE
    pid = next(iter(LIVE))
    pids.mkdir()
    (pids / "x").write_text(f"{pid} 1")  # start time mismatch = a different process now owns the pid
    kill_pidfiles(str(pids))
    time.sleep(0.2)
    assert t.is_alive()
    kill_all()
    t.join(5)


def test_reaper_racing_pidfile_writer_never_leaves_orphan(tmp_path):
    """Regression: a non-atomic pidfile write let the reaper read it half-written, delete it and miss the agent."""
    pids = tmp_path / "pids"
    for i in range(30):
        res = {}
        t = threading.Thread(target=lambda: res.update(r=sh(["sleep", "30"], str(tmp_path), pidfile=str(pids / f"d{i}"))))
        t.start()
        end = time.time() + 5
        while time.time() < end and t.is_alive() and not (pids / f"d{i}").exists():
            kill_pidfiles(str(pids))  # hammer the reaper while the writer is publishing
        kill_pidfiles(str(pids))
        t.join(5)
        assert not t.is_alive() and res["r"][0] in (-15, -9), f"round {i}: agent survived the reaper"


def test_term_then_kill_for_processes_ignoring_term(tmp_path):
    """F05: TERM first, bounded wait, then KILL."""
    from orca_lite.runtime import TERM_GRACE
    t0 = time.time()
    rc, out = sh(["sh", "-c", "trap '' TERM; sleep 60"], str(tmp_path), timeout=0.5)
    assert rc == 124 and time.time() - t0 < 0.5 + TERM_GRACE + 2


def test_launcher_records_child_even_if_parent_forgets_it(tmp_path):
    """F05 crash window: the child registers itself before exec, so a parent that dies right after fork
    (simulated: we never track the Popen) still leaves a pidfile the reaper can act on."""
    import subprocess
    from orca_lite.runtime import LAUNCH
    pf = tmp_path / "pids" / "x"
    pf.parent.mkdir()
    p = subprocess.Popen(["sh", "-c", LAUNCH, str(pf), "sleep", "60"], start_new_session=True)
    end = time.time() + 5
    while time.time() < end and not pf.exists():
        time.sleep(0.02)
    kill_pidfiles(str(pf.parent))
    assert p.wait(timeout=10) in (-15, -9)
