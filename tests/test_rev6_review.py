"""Rev6 review (3 findings): pin in git worktrees, reap_orphans fd leak, folded prompt echo."""
import os
import subprocess

from orca_lite import runtime
from orca_lite.runtime import REVIEW_PROMPT, PLAN_PROMPT, RunLock, check_candidates, reap_orphans, state_root
from test_recovery import git, make_repo


def test_pin_works_in_a_git_worktree(tmp_path, monkeypatch):
    """In a worktree/submodule `.git` is a FILE: the pin must still be written (to the real git dir) so a process with
    another environment finds the same state."""
    main = make_repo(tmp_path)
    wt = str(tmp_path / "wt")
    git("worktree", "add", "-q", wt, cwd=main)
    assert os.path.isfile(os.path.join(wt, ".git"))
    first = state_root(wt)
    monkeypatch.setenv("ORCA_LITE_HOME", str(tmp_path / "other-env"))
    assert state_root(wt) == first
    monkeypatch.delenv("ORCA_LITE_HOME")
    monkeypatch.setenv("HOME", str(tmp_path / "other-home"))
    assert state_root(wt) == first


def test_reap_orphans_closes_every_lock_it_opens(tmp_path, monkeypatch):
    sd = tmp_path / "state"
    for rid in ("live", "dead"):
        (sd / rid / "pids").mkdir(parents=True)
    held = RunLock(str(sd / "live" / "lock"))
    assert held.try_acquire()  # a live coordinator
    opened = []
    orig = RunLock.__init__

    def spy(self, path):
        orig(self, path)
        opened.append(self)
    monkeypatch.setattr(RunLock, "__init__", spy)
    reap_orphans(str(sd))
    mine = [l for l in opened if l is not held]
    assert len(mine) == 2 and all(l.f.closed for l in mine)
    held.close()


def _fold(text, width=38, prefix="│ "):
    """What a TUI does when it echoes input: hard wrap at a fixed column and prefix every line."""
    out = []
    for line in text.splitlines():
        while len(line) > width:
            out.append(prefix + line[:width])
            line = line[width:]
        out.append(prefix + line)
    return "\n".join(out)


def _check(c):
    if c.get("done") is True:
        return "DONE"
    raise runtime.PlanError("not an answer")


def test_folded_echo_of_review_prompt_is_not_an_answer():
    prompt = REVIEW_PROMPT.format(goal="g", tasks="t", summary="s", default="a")
    echo = _fold(prompt)
    try:
        r = check_candidates(echo, prompt, _check)
    except runtime.PlanError:
        return
    raise AssertionError(f"echo accepted as a verdict: {r}")


def test_answer_after_folded_echo_still_counts():
    prompt = REVIEW_PROMPT.format(goal="g", tasks="t", summary="s", default="a")
    assert check_candidates(_fold(prompt) + '\n{"done": true}\n', prompt, _check) == "DONE"
    assert check_candidates('{"done": true}', prompt, _check) == "DONE"  # no echo: a plain answer
