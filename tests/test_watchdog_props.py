"""Property test for the 3-minute watchdog over random cron timelines (F02/F03/T03/T05/T06/T13).
Each spawned coordinator behaves randomly: never takes over (dies at startup), takes over and beats,
takes over and hangs, or takes over and finishes."""
import os
import tempfile
import time

from hypothesis import given, settings, strategies as st

from orca_lite.cli import watchdog
from orca_lite.runtime import RunLock, _start_time
from orca_lite.store import Store

ME = f"{os.getpid()} {_start_time(os.getpid())}"
MAX_RESUMES, TICK, TTL, STALE = 3, 180, 300, 120


@settings(max_examples=150, deadline=None)
@given(behaviours=st.lists(st.sampled_from(["crash", "live", "hang", "finish"]), max_size=8),
       live_ticks=st.integers(1, 30), first_hangs=st.booleans(), manual_at=st.one_of(st.none(), st.integers(0, 20)))
def test_watchdog_timelines(behaviours, live_ticks, first_hangs, manual_at):
    with tempfile.TemporaryDirectory() as repo:
        clock = [time.time()]
        cfg = {"run": {"max_resumes": MAX_RESUMES, "stale_after": STALE, "claim_ttl": TTL, "notify_attempts": 8,
                       "on_finish": f"echo {{notify_id}} >> {repo}/notified"}}
        store = Store(os.path.join(repo, ".orca-lite", "state.db"))
        rid = store.create_run("g")
        store.set_run(rid, status="running")
        lock_path = os.path.join(repo, ".orca-lite", rid, "lock")
        holder = {"lock": None, "hung": False, "ticks": 0, "instance": None}
        n_inst = [0]

        def take_over(hung, claim):
            lk = RunLock(lock_path)
            assert lk.try_acquire(), "spawned while another coordinator holds the run"  # never two coordinators
            n_inst[0] += 1
            inst = f"i{n_inst[0]}"
            assert store.take_over(rid, inst, ME, claim, now=clock[0]) is None
            holder.update(lock=lk, hung=hung, ticks=0, instance=inst)

        take_over(first_hangs, None)  # the original coordinator
        queue = list(behaviours)
        spawns, kills = [], []

        def spawn(_rid, claim, _log):
            assert store.run(rid)["recovery_id"] == claim
            b = queue.pop(0) if queue else "crash"  # after the script: dies at startup forever
            spawns.append(b)
            if b in ("live", "hang", "finish"):
                take_over(b == "hang", claim)
            if b == "finish":
                store.finish_run(rid, "completed")
                holder["lock"].release()
                holder["lock"] = None

        def kill(pid):
            assert holder["lock"] is not None and holder["hung"], "killed a coordinator that was making progress"
            kills.append(pid)
            holder["lock"].release()
            holder["lock"] = None

        for tick in range(400):
            clock[0] += TICK
            if holder["lock"] is not None and not holder["hung"]:
                holder["ticks"] += 1
                assert store.beat(rid, holder["instance"], clock[0]) is not None
                if holder["ticks"] >= live_ticks:  # a live coordinator eventually dies
                    holder["lock"].release()
                    holder["lock"] = None
            if manual_at == tick and holder["lock"] is None and store.run(rid)["status"] == "running":
                take_over(False, None)  # a person runs `orca-lite resume` (no claim) between cron ticks
            claims_before = store.run(rid)["resumes"]
            watchdog(cfg, store, repo, [], spawn=spawn, kill=kill, now=lambda: clock[0], settle_s=0.5)
            run = store.run(rid)
            assert run["resumes"] == len(spawns) <= MAX_RESUMES, "budget not charged exactly once per spawn"
            assert run["resumes"] - claims_before <= 1
            if run["status"] in ("completed", "failed") and holder["lock"] is None \
                    and store.delivery(rid)["state"] == "sent":
                break
        run = store.run(rid)
        if holder["lock"] is not None:
            holder["lock"].release()
        assert run["status"] in ("completed", "failed"), (run["status"], spawns)  # never stuck forever
        notes = open(f"{repo}/notified").read().split() if os.path.exists(f"{repo}/notified") else []
        assert notes == [f"{rid}-{run['status']}-1"], "exactly one delivery, with a stable id"
        if run["status"] == "failed":
            assert "died" in run["reason"]
        assert len(kills) <= len([b for b in spawns if b == "hang"]) + int(first_hangs)
