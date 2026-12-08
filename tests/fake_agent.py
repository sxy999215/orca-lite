"""Stand-in for claude/codex: plans, works (writes files, fails once on 'flaky'), reviews once with a fix-up."""
import json
import os
import re
import sys

prompt = sys.stdin.read()
state = os.environ["FAKE_STATE"]
os.makedirs(state, exist_ok=True)

if "You are the planner" in prompt:
    print("Sure, here is the plan:\n```json\n" + json.dumps({"tasks": [
        {"id": "a", "title": "alpha", "spec": "write alpha.txt", "deps": []},
        {"id": "b", "title": "flaky", "spec": "write flaky.txt", "deps": []},
        {"id": "c", "title": "gamma", "spec": "write gamma.txt using alpha", "deps": ["a"]},
    ]}) + "\n```")
elif "final reviewer" in prompt:
    first = not os.path.exists(f"{state}/reviewed")
    open(f"{state}/reviewed", "a").close()
    print(json.dumps({"done": False, "tasks": [{"id": "docs", "title": "docs", "spec": "write docs.txt", "deps": ["c"]}]}
                     if first else {"done": True}))
else:
    title = re.search(r"YOUR TASK \((.+?)\):", prompt).group(1)
    if title == "flaky" and not os.path.exists(f"{state}/flaky-once"):
        open(f"{state}/flaky-once", "w").close()
        open("flaky.txt", "w").write("BAD\n")  # verify rejects this
        print("wrote something broken")
        sys.exit(0)
    if title == "gamma":
        assert os.path.exists("alpha.txt"), "dependency output missing"
    open(f"{title}.txt", "w").write(f"{title} ok\n")
    print(f"created {title}.txt")
