"""Real-run failure (0.2.6 + Codex, calculator project): the CLI echoes the whole conversation -- the prompt's example
JSON, then the answer, then the answer again. Planning must pick the real answer."""
import json

import pytest

from orca_lite.plan import PlanError, extract_json, json_candidates
from orca_lite.runtime import PLAN_PROMPT, Brain, Git
from test_recovery import make_repo

ANSWER = {"tasks": [
    {"id": "core", "title": "calculator core", "spec": "implement calc.py with add/sub/mul/div", "deps": []},
    {"id": "cli", "title": "cli", "spec": "implement main.py REPL using calc.py", "deps": ["core"]},
    {"id": "tests", "title": "tests", "spec": "pytest tests for calc.py incl. division by zero", "deps": ["core"]},
]}
PROMPT = PLAN_PROMPT.format(goal="build a calculator", agents="codex", default="codex")
TRANSCRIPT = (
    "[2026-12-08T03:20:11] OpenAI Codex v0.x\n--------\nuser\n" + PROMPT +
    "\n\n[2026-12-08T03:20:40] codex\n\nHere is the plan:\n" + json.dumps(ANSWER, indent=2) +
    "\n[2026-12-08T03:20:41] tokens used: 1834\n" + json.dumps(ANSWER) + "\n")


def test_transcript_has_several_json_objects_and_old_parser_glued_them():
    cands = json_candidates(TRANSCRIPT)
    assert ANSWER in cands and len(cands) >= 3
    glued = TRANSCRIPT[TRANSCRIPT.find("{"): TRANSCRIPT.rfind("}") + 1]  # what 0.2.6 tried to parse
    with pytest.raises(json.JSONDecodeError):
        json.loads(glued)


def test_planner_picks_the_real_answer_from_a_codex_echo(tmp_path):
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r")
    (tmp_path / "t.txt").write_text(TRANSCRIPT)
    b = Brain({"codex": {"cmd": ["cat", str(tmp_path / "t.txt")]}}, "codex", g, 30)
    tasks = b.plan("build a calculator", "codex")
    assert [t["id"] for t in tasks] == ["core", "cli", "tests"]


def test_echoed_prompt_example_alone_is_not_a_plan(tmp_path):
    """Only the prompt came back (the model never answered): the example must not be mistaken for a plan."""
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r")
    (tmp_path / "t.txt").write_text("user\n" + PROMPT + "\n")
    from orca_lite.runtime import BrainError
    b = Brain({"codex": {"cmd": ["cat", str(tmp_path / "t.txt")]}}, "codex", g, 30)
    with pytest.raises(BrainError) as e:
        b.plan("build a calculator", "codex")
    assert e.value.category == "bad_output"


def test_extract_json_still_prefers_last_valid_object():
    assert extract_json('noise {"a": 1} more {broken} {"b": 2} tail') == {"b": 2}
    with pytest.raises(PlanError):
        extract_json("no json here {not json}")


def test_check_requires_parseable_json(tmp_path, capsys):
    """`orca-lite check` must fail an agent whose output our parser cannot read (it used to grep a word)."""
    from orca_lite.cli import main
    repo = make_repo(tmp_path)
    for cmd, ok in (('["sh", "-c", "echo ORCA_OK"]', False),
                    ('["sh", "-c", "echo noise; echo \'{\\"orca\\": \\"ok\\"}\'; echo more noise"]', True)):
        open(f"{repo}/orca-lite.toml", "w").write(
            f'[run]\nverify = "true"\n[roles]\nplanner = "g"\nworker = "g"\nreviewer = "g"\n[agents.g]\ncmd = {cmd}\n')
        try:
            main(["--repo", repo, "check"])
            code = 0
        except SystemExit as e:
            code = e.code
        assert (code == 0) == ok, capsys.readouterr().out


@pytest.mark.parametrize("output,expect", [
    ('{"done": true}', ("done", None)),                                        # plain answer, equal to the example
    (None, ("done", None)),                                                    # echo + the same answer
    ("ECHO_ONLY", "bad_output"),                                               # echo only: never a "done"
])
def test_review_done_vs_echoed_example(tmp_path, output, expect):
    from orca_lite.runtime import REVIEW_PROMPT, BrainError
    repo = make_repo(tmp_path)
    g = Git(repo)
    g.init("r")
    prompt = REVIEW_PROMPT.format(goal="g", tasks="", summary=g.summary(), default="codex")
    if output is None:
        output = "user\n" + prompt + "\ncodex\n" + '{"done": true}'
    elif output == "ECHO_ONLY":
        output = "user\n" + prompt + "\n"
    (tmp_path / "o.txt").write_text(output)
    b = Brain({"codex": {"cmd": ["cat", str(tmp_path / "o.txt")]}}, "codex", g, 30)
    if expect == "bad_output":
        with pytest.raises(BrainError) as e:
            b.review("g", [], g.summary(), "codex")
        assert e.value.category == "bad_output"
    else:
        assert b.review("g", [], g.summary(), "codex") == expect
