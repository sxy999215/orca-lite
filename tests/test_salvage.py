"""0.3.0: a failed attempt's work is kept as refs/orca-lite/failed/<rid>/<task>-<dispatch> before its worktree goes."""
import os
import sys

from orca_lite.coordinator import Job
from orca_lite.runtime import Git, Threads, state_root
from orca_lite.store import Store
from test_recovery import git, make_repo

HERE = os.path.dirname(os.path.abspath(__file__))


def _setup(tmp_path):
    repo = make_repo(tmp_path)
    store = Store()
    rid = store.create_run("g")
    store.add_tasks(rid, [{"id": f"{rid}.ex", "title": "ex", "spec": "s", "deps": [], "agent": "x"}], status="running")
    store.move_task(f"{rid}.ex", "pending", "ready")
    g = Git(repo)
    g.init(rid)
    job = Job(store.start_dispatch(f"{rid}.ex"), f"{rid}.ex", "x", "p")
    g.prepare(job)
    return repo, rid, g, job


def _refs(repo, rid):
    return git("for-each-ref", "--format=%(refname)", f"refs/orca-lite/failed/{rid}/", cwd=repo).split()


def test_agent_crash_keeps_uncommitted_work(tmp_path):
    """The London case: the agent wrote an extractor, then failed before anything was committed."""
    repo, rid, g, job = _setup(tmp_path)
    o = Threads({"x": {"cmd": ["sh", "-c", "mkdir -p src && echo 'skip XObject' > src/Extract.kt; exit 3"]}},
                g, 30)._work(job)
    assert not o.ok
    g.cleanup(job, salvage=f"[{o.kind}] {o.error[:80]}")
    refs = _refs(repo, rid)
    assert refs == [f"refs/orca-lite/failed/{rid}/ex-{job.dispatch_id}"]
    assert git("show", f"{refs[0]}:src/Extract.kt", cwd=repo) == "skip XObject"
    assert "nonzero" in git("log", "-1", "--format=%B", refs[0], cwd=repo)
    assert not os.path.exists(job.path) and job.branch not in git("branch", "--list", job.branch, cwd=repo)


def test_committed_but_rejected_work_is_kept(tmp_path):
    repo, rid, g, job = _setup(tmp_path)
    open(os.path.join(job.path, "a.kt"), "w").write("v1\n")
    g.commit(job, "a")  # verify then rejects it
    open(os.path.join(job.path, "b.kt"), "w").write("half done\n")  # plus uncommitted work on top
    g.cleanup(job, salvage="[verify] tests failed")
    ref = _refs(repo, rid)[0]
    assert git("show", f"{ref}:a.kt", cwd=repo) == "v1" and git("show", f"{ref}:b.kt", cwd=repo) == "half done"


def test_nothing_kept_without_change_or_on_success(tmp_path):
    repo, rid, g, job = _setup(tmp_path)
    g.cleanup(job, salvage="[timeout] nothing written")
    assert _refs(repo, rid) == []
    job2 = Job("d2", job.task_id, "x", "p")
    g.prepare(job2)
    open(os.path.join(job2.path, "ok.kt"), "w").write("merged\n")
    g.cleanup(job2)  # a successful attempt: its work is already merged
    assert _refs(repo, rid) == []


def test_ignored_files_skipped_and_nothing_else_touched(tmp_path):
    repo, rid, g, job = _setup(tmp_path)
    open(os.path.join(job.path, ".gitignore"), "w").write("build/\n")
    os.makedirs(os.path.join(job.path, "build"))
    open(os.path.join(job.path, "build", "huge.bin"), "w").write("x" * 1000)
    open(os.path.join(job.path, "Main.kt"), "w").write("fun main() {}\n")
    head = git("rev-parse", "HEAD", cwd=repo)
    g.cleanup(job, salvage="[nonzero] x")
    ref = _refs(repo, rid)[0]
    names = git("ls-tree", "-r", "--name-only", ref, cwd=repo).split()
    assert "Main.kt" in names and not any(n.startswith("build/") for n in names)
    assert git("rev-parse", "HEAD", cwd=repo) == head and git("status", "--porcelain", cwd=repo) == ""
    assert not [f for f in os.listdir(g.root) if f.startswith("salvage-")]  # temp index removed


def test_end_to_end_failed_attempt_listed_in_report(tmp_path, monkeypatch):
    """flaky's first attempt writes BAD, verify rejects it, the retry succeeds: exactly that attempt is kept."""
    from orca_lite.cli import main
    monkeypatch.setenv("ORCA_LITE_STATE", str(tmp_path / "machine"))
    repo = make_repo(tmp_path)
    open(os.path.join(repo, "orca-lite.toml"), "w").write(f"""
[run]
admission_spacing = 0
min_free_mb = 0
agent_mem_mb = 0
verify = "! grep -rqs BAD --include=*.txt ."
[roles]
planner = "fake"
worker = "fake"
reviewer = "fake"
[agents.fake]
cmd = ["{sys.executable}", "{HERE}/fake_agent.py"]
env = {{ FAKE_STATE = "{tmp_path}/fs" }}
""")
    try:
        main(["--repo", repo, "run", "build stuff"])
    except SystemExit:
        pass
    st = Store(os.path.join(state_root(repo), "state.db"))
    rid = st.db.execute("SELECT id FROM runs").fetchone()[0]
    assert st.run(rid)["status"] == "completed"
    refs = _refs(repo, rid)
    assert len(refs) == 1 and refs[0].startswith(f"refs/orca-lite/failed/{rid}/b-"), refs
    assert git("show", f"{refs[0]}:flaky.txt", cwd=repo) == "BAD"
    report = open(os.path.join(state_root(repo), rid, "report.md")).read()
    assert refs[0] in report and "git checkout -b rescue" in report
