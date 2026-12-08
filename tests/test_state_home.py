"""0.2.6 rev6: all orca-lite state lives OUTSIDE the project (state_root)."""
import os
import subprocess
import sys

from orca_lite.runtime import Git, state_root
from orca_lite.store import Store
from test_recovery import git, make_repo

HERE = os.path.dirname(os.path.abspath(__file__))


def _cfg(repo, tmp_path):
    open(os.path.join(repo, "orca-lite.toml"), "w").write(f"""
[run]
max_review_rounds = 0
admission_spacing = 0
min_free_mb = 0
agent_mem_mb = 0
verify = "true"
[roles]
planner = "fake"
worker = "fake"
reviewer = "fake"
[agents.fake]
cmd = ["{sys.executable}", "{HERE}/fake_agent.py"]
env = {{ FAKE_STATE = "{tmp_path}/fs" }}
""")


def test_new_project_keeps_nothing_inside_the_repo(tmp_path, monkeypatch):
    repo = make_repo(tmp_path)
    root = state_root(repo)
    assert not root.startswith(os.path.realpath(repo)) and os.path.basename(root).startswith("repo-")
    assert open(os.path.join(root, "REPO")).read().strip() == os.path.realpath(repo)
    g = Git(repo)
    g.init("r1")
    assert g.root.startswith(root) and os.path.isdir(g.integ)
    assert not os.path.exists(os.path.join(repo, ".orca-lite"))
    assert ".orca-lite" not in open(os.path.join(repo, ".git", "info", "exclude")).read()  # no repo edits
    assert git("status", "--porcelain", cwd=repo) == ""


def test_git_clean_in_the_project_cannot_destroy_a_run(tmp_path):
    repo = make_repo(tmp_path)
    store = Store(os.path.join(state_root(repo), "state.db"))
    rid = store.create_run("g")
    g = Git(repo)
    g.init(rid)
    git("clean", "-fdx", cwd=repo)                    # a person / build tool / AI cleaning the project
    subprocess.run(["rm", "-rf", os.path.join(repo, ".orca-lite")], check=True)
    assert store.run(rid)["goal"] == "g" and os.path.isdir(g.integ)
    assert os.path.exists(os.path.join(state_root(repo), "state.db"))


def test_same_named_repos_never_collide(tmp_path):
    a, b = tmp_path / "x" / "app", tmp_path / "y" / "app"
    for d in (a, b):
        d.mkdir(parents=True)
    assert state_root(str(a)) != state_root(str(b))
    assert os.path.basename(state_root(str(a))).startswith("app-")


def test_legacy_project_keeps_its_in_repo_state(tmp_path):
    repo = make_repo(tmp_path)
    legacy = os.path.join(repo, ".orca-lite")
    Store(os.path.join(legacy, "state.db"))  # an older orca-lite already ran here
    assert state_root(repo) == os.path.realpath(legacy)
    assert open(os.path.join(repo, ".git", "orca-lite-state")).read().strip() == os.path.realpath(legacy)


def test_end_to_end_run_leaves_the_project_untouched(tmp_path, monkeypatch):
    from orca_lite.cli import main
    monkeypatch.setenv("ORCA_LITE_STATE", str(tmp_path / "machine"))
    repo = make_repo(tmp_path)
    _cfg(repo, tmp_path)
    try:
        main(["--repo", repo, "run", "build stuff"])
    except SystemExit:
        pass
    assert not os.path.exists(os.path.join(repo, ".orca-lite"))
    assert git("status", "--porcelain", cwd=repo) == "?? orca-lite.toml"
    rid = Store(os.path.join(state_root(repo), "state.db")).db.execute("SELECT id FROM runs").fetchone()[0]
    assert os.path.exists(os.path.join(state_root(repo), rid, "report.md"))


def test_state_dir_is_pinned_so_every_process_agrees(tmp_path, monkeypatch):
    """The cron watchdog / a resumed coordinator may run with a different environment (no ORCA_LITE_HOME, other
    XDG vars) or after someone created <repo>/.orca-lite: it must still find the same state, never split it."""
    repo = make_repo(tmp_path)
    first = state_root(repo)
    monkeypatch.setenv("ORCA_LITE_HOME", str(tmp_path / "elsewhere"))
    assert state_root(repo) == first
    monkeypatch.delenv("ORCA_LITE_HOME")
    assert state_root(repo) == first
    Store(os.path.join(repo, ".orca-lite", "state.db"))
    assert state_root(repo) == first
    git("clean", "-fdx", cwd=repo)
    assert state_root(repo) == first
