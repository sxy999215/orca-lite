"""Parse and validate AI-produced task DAGs."""
import json
import re


class PlanError(ValueError):
    pass


SCAN_MAX = 4 * 1024 * 1024  # JSON answers sit near the end of a transcript; bound the scan


def json_candidates(text):
    """Every complete JSON object in text, in order (outer objects only). Survives CLIs that echo the whole
    conversation -- prompt example + answer + answer again -- where "first { .. last }" glues them into garbage."""
    text, dec, out, i = text[-SCAN_MAX:], json.JSONDecoder(), [], 0
    while (i := text.find("{", i)) >= 0:
        try:
            v, end = dec.raw_decode(text, i)
            if isinstance(v, dict):
                out.append(v)
                i = end
                continue
        except json.JSONDecodeError:
            pass
        i += 1
    return out


def extract_json(text):
    """The last complete JSON object in the text."""
    cands = json_candidates(text)
    if not cands:
        raise PlanError("no JSON object found in agent output")
    return cands[-1]


def validate(raw_tasks, agents, default_agent, known_ids=()):
    """Return normalized tasks; deps may reference earlier-known ids. Rejects dupes, dangling deps, cycles."""
    if not isinstance(raw_tasks, list) or not raw_tasks:
        raise PlanError("tasks must be a non-empty list")
    out, ids = [], set()
    for t in raw_tasks:
        if not isinstance(t, dict):
            raise PlanError("task must be an object")
        tid = str(t.get("id", "")).strip()
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,40}", tid):
            raise PlanError(f"bad task id {tid!r}")
        if tid in ids or tid in known_ids:
            raise PlanError(f"duplicate task id {tid}")
        ids.add(tid)
        spec = str(t.get("spec", "")).strip()
        if not spec:
            raise PlanError(f"task {tid} has empty spec")
        deps = t.get("deps", []) or []
        if not isinstance(deps, list):
            raise PlanError(f"task {tid}: deps must be a list")
        agent = t.get("agent") if t.get("agent") in agents else default_agent
        out.append({"id": tid, "title": str(t.get("title") or tid)[:80], "spec": spec,
                    "deps": [str(d) for d in deps], "agent": agent,
                    "readonly": t.get("readonly") is True})
    universe = ids | set(known_ids)
    for t in out:
        for d in t["deps"]:
            if d == t["id"] or d not in universe:
                raise PlanError(f"task {t['id']}: bad dep {d}")
    topo_order(out)
    return out


def topo_order(tasks):
    """Kahn's algorithm over the new tasks only; raises on cycle."""
    local = {t["id"] for t in tasks}
    indeg = {t["id"]: sum(d in local for d in t["deps"]) for t in tasks}
    kids = {t["id"]: [] for t in tasks}
    for t in tasks:
        for d in t["deps"]:
            if d in local:
                kids[d].append(t["id"])
    queue = [i for i, n in indeg.items() if n == 0]
    order = []
    while queue:
        i = queue.pop()
        order.append(i)
        for k in kids[i]:
            indeg[k] -= 1
            if indeg[k] == 0:
                queue.append(k)
    if len(order) != len(tasks):
        raise PlanError("dependency cycle")
    return order
