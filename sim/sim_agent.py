"""Simulated AI CLI (agy / claude). Behaviour is driven by keywords in the task spec and by env:
AGENT_NAME, SIM_STATE (dir), SIM_PLAN (json file), SIM_REVIEW (done|fix-once|garbage)."""
import json
import os
import re
import sys
import time

prompt = sys.argv[1] if len(sys.argv) > 1 else sys.stdin.read()
me = os.environ["AGENT_NAME"]
state = os.environ["SIM_STATE"]
os.makedirs(state, exist_ok=True)


def log(event, what=""):
    with open(f"{state}/events.log", "a") as f:
        f.write(f"{time.time():.3f} {os.getpid()} {me} {event} {what}\n")


if me in os.environ.get("SIM_DOWN", "").split(","):  # this AI's service is down for every role
    log("down", "rate limit")
    print("Error: 429 rate limit exceeded for this account. Try again later.", file=sys.stderr)
    sys.exit(1)

if "You are the planner" in prompt:
    log("plan")
    if os.environ.get("SIM_PLAN_HANG"):
        time.sleep(10_000)
    time.sleep(float(os.environ.get("SIM_PLAN_SLOW", 0)))
    print(open(os.environ["SIM_PLAN"]).read())
    sys.exit(0)

if "final reviewer" in prompt:
    mode = os.environ.get("SIM_REVIEW", "done")
    n = len([x for x in open(f"{state}/events.log")] if os.path.exists(f"{state}/events.log") else [])
    log("review", mode)
    time.sleep(float(os.environ.get("SIM_REVIEW_SLOW", 0)))
    if mode == "garbage":
        print("Sorry, I could not access the repository (permission denied).")
    elif mode == "fix-once" and not os.path.exists(f"{state}/fixed"):
        open(f"{state}/fixed", "w").close()
        print(json.dumps({"done": False, "tasks": [
            {"id": "polish", "title": "polish", "spec": "WRITE polish.txt reviewed-and-fixed", "deps": []}]}))
    else:
        print('```json\n{"done": true}\n```')
    sys.exit(0)

spec = prompt.split("YOUR TASK", 1)[1].split("When finished", 1)[0]
title = re.search(r"\((.+?)\):", spec).group(1)
log("start", title)
if f"HANG_ON {me}" in spec:  # e.g. waiting forever on a permission prompt
    time.sleep(10_000)
if f"NOCHANGE_ON {me}" in spec:  # command rejected, agent gives up but exits 0
    print("Error: permission denied for `npm install`. I was not able to complete the task.")
    log("end", title)
    sys.exit(0)
m = re.search(r"SLOW (\d+)", spec)
if m:
    time.sleep(int(m.group(1)))
if "BREAK_ONCE" in spec and not os.path.exists(f"{state}/broke-{title}"):
    open(f"{state}/broke-{title}", "w").close()
    open("broken.txt", "w").write("BAD\n")
    print("done (but secretly broken)")
    log("end", title)
    sys.exit(0)
for fname, content in re.findall(r"WRITE (\S+) (\S+)", spec):
    if "FILE_FROM_DEP" in spec:
        assert os.path.exists("base.txt"), "dependency output missing in my worktree"
    with open(fname, "a") as f:  # append: a retry on top of a sibling's merged file resolves the conflict
        f.write(f"{content}\n")
if "FAIL_AFTER_WRITE" in spec:  # wrote real work, then the toolchain blew up (e.g. kotlinc not found)
    print("error: kotlinc: command not found", file=sys.stderr)
    log("end", title)
    sys.exit(1)
print(f"{title}: done by {me}")
log("end", title)
