"""Real-run failure #2 (0.2.6 rev2 + Codex, calculator, repo without .gitignore):
caches got committed, so verify regenerating them looked like 'verify modified tracked files'; and the planner/worker
were never told the verify command, so the test task was not ordered after the code it tests."""
import os

from orca_lite.coordinator import Config, Coordinator, Job
from orca_lite.runtime import Brain, Git, Threads
from orca_lite.store import Store
from test_r024 import FEx, FWS
from test_recovery import Inline, QUIET, git, make_repo, one_task_run


def test_python_caches_are_never_committed_and_do_not_break_merge_verify(tmp_path):
    repo = make_repo(tmp_path)  # no .gitignore, like the real run
    store, rid = one_task_run(repo)
    g = Git(repo, verify="python3 -c 'import calc; assert calc.add(2, 3) == 5'")
    g.init(rid)
    job = Job(store.start_dispatch(f"{rid}.a"), f"{rid}.a", "x", "p")
    g.prepare(job)
    agent = ("printf 'def add(a, b):\\n    return a + b\\n' > calc.py; "
             "python3 -c 'import calc'")  # the AI ran the code itself: __pycache__ appears
    o = Threads({"x": {"cmd": ["sh", "-c", agent]}}, g, 30)._work(job)
    assert o.ok, o.error
    tree = git("ls-tree", "-r", "--name-only", job.branch, cwd=repo).split()
    assert "calc.py" in tree and not any("__pycache__" in p for p in tree), tree
    ok, err, sha = g.merge(job)
    assert ok, err


def test_planner_is_told_the_verify_command_and_the_dependency_rule(tmp_path):
    repo = make_repo(tmp_path)
    g = Git(repo, verify="python3 -m unittest discover -s tests -v")
    g.init("r")
    (tmp_path / "prompt.txt").write_text("")
    b = Brain({"x": {"cmd": ["sh", "-c", f"cat > {tmp_path}/prompt.txt; echo '{{\"tasks\": [{{\"id\": \"a\", "
                                         f"\"title\": \"a\", \"spec\": \"s\", \"deps\": []}}]}}'"]}}, "x", g, 30)
    b.plan("build a calculator", "x")
    p = (tmp_path / "prompt.txt").read_text()
    assert "python3 -m unittest discover -s tests -v" in p
    assert "deps" in p and "tests" in p.lower() and "MUST" in p


def test_worker_is_told_the_verify_command():
    store = Store()
    ex = FEx(hang=True)

    class B:
        def plan(self, goal, agent, fb=""):
            return [{"id": "a", "title": "a", "spec": "write calc.py", "deps": []}]
    c = Coordinator.start(store, "g", Config(agents=("x",), default_agent="x", verify_cmd="python3 -m pytest -q"),
                          ex, FWS(), B(), runner=Inline(), **QUIET)
    for _ in range(3):
        c.tick()
    assert ex.jobs and "python3 -m pytest -q" in ex.jobs[0].prompt
