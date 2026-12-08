"""End-to-end with real git worktrees and a fake agent CLI: plan -> parallel work -> verify/retry -> merge -> review round."""
import os
import subprocess
import sys

from orca_lite.cli import main

HERE = os.path.dirname(os.path.abspath(__file__))


def git(*a, cwd):
    return subprocess.run(["git", *a], cwd=cwd, check=True, capture_output=True, text=True).stdout


def test_end_to_end(tmp_path, monkeypatch):
    monkeypatch.setenv("ORCA_LITE_STATE", str(tmp_path / "machine"))
    repo = tmp_path / "repo"
    repo.mkdir()
    git("init", "-q", "-b", "main", cwd=repo)
    (repo / "README").write_text("hi\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init", cwd=repo)
    (repo / "orca-lite.toml").write_text(f"""
[run]
max_concurrent = 2
admission_spacing = 0
min_free_mb = 0
agent_mem_mb = 0
verify = "! grep -rq BAD --include='*.txt' ."
on_finish = "echo {{status}} > {tmp_path}/notified"
[roles]
planner = "fake"
worker = "fake"
reviewer = "fake"
[agents.fake]
cmd = ["{sys.executable}", "{HERE}/fake_agent.py"]
env = {{ FAKE_STATE = "{tmp_path}/state" }}
""")
    monkeypatch.chdir(repo)
    try:
        main(["run", "build stuff"])
    except SystemExit as e:
        assert e.code == 0
    branches = git("branch", "--list", "orca-lite/*", cwd=repo).split()
    integ = [b for b in branches if b.count("/") == 1][0]
    files = set(git("ls-tree", "--name-only", integ, cwd=repo).split())
    assert {"alpha.txt", "flaky.txt", "gamma.txt", "docs.txt"} <= files
    assert git("show", f"{integ}:flaky.txt", cwd=repo) == "flaky ok\n"
    assert (tmp_path / "notified").read_text().strip() == "completed"
    assert git("status", "--porcelain", cwd=repo).strip() == "?? orca-lite.toml"  # user's checkout untouched
    assert not git("branch", "--list", "orca-lite-task/*", cwd=repo).strip()  # task branches cleaned up


def test_setup_hook_deps_available_but_never_committed(tmp_path, monkeypatch):
    monkeypatch.setenv("ORCA_LITE_STATE", str(tmp_path / "machine"))
    """Worktrees lack untracked deps; setup provides them and they must not leak into commits
    (a symlinked node_modules is NOT matched by a `node_modules/` ignore rule)."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git("init", "-q", "-b", "main", cwd=repo)
    (repo / ".gitignore").write_text("node_modules/\n")
    git("add", ".", cwd=repo)
    git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "init", cwd=repo)
    deps = tmp_path / "shared_deps"
    deps.mkdir()
    (deps / "ready").write_text("1")
    (repo / "orca-lite.toml").write_text(f"""
[run]
max_review_rounds = 1
admission_spacing = 0
min_free_mb = 0
agent_mem_mb = 0
setup = "ln -sfn {deps} node_modules"
verify = "test -f node_modules/ready && ! grep -rq BAD --include='*.txt' ."
[roles]
planner = "fake"
worker = "fake"
reviewer = "fake"
[agents.fake]
cmd = ["{sys.executable}", "{HERE}/fake_agent.py"]
env = {{ FAKE_STATE = "{tmp_path}/state" }}
""")
    monkeypatch.chdir(repo)
    try:
        main(["run", "build stuff"])
    except SystemExit as e:
        assert e.code == 0
    integ = [b for b in git("branch", "--list", "orca-lite/*", cwd=repo).replace("+", "").split()][0]
    tree = git("ls-tree", "-r", "--name-only", integ, cwd=repo).split()
    assert "alpha.txt" in tree and not any(p.startswith("node_modules") for p in tree), tree
