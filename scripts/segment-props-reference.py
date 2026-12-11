"""Count the where-filter checks of make hosted-segment-props-check independently.

Usage: python3 -I scripts/segment-props-reference.py <summaries dir> <counts.json> [zone]

For each workspace in counts.json, reads its published summary
(<dir>/<workspace>.json), decodes the packed event extract with its
properties (the q column), and counts again what the page showed:

  drill_1   visitors who did EVENT, and per value of KEY, EVENT with it
  drill_3   the same among the visitors of the two-step segment (AND)
  plain     the column of three AND conditions (each row: rows 1..k)
  ordered   the funnel of the three steps in order (each row: steps 1..k)
  starts_with  the funnel with step 3 "KEY starts with ..."
  split     step 2 split by a key: per value, the visitors at step 2 with
            it, and of them those who reach the last step

Written apart from the Go code with its own method: the filters are
tested by a table of Python functions, and a funnel tries every
occurrence of step 1 as a start, then the earliest match of each later
step. Meaning as ADR-038: is_not and not_contains pass an event without
the key; contains, starts_with and matches need the key; days of the
range are in the workspace's time zone.
"""
import json
import re
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

OPS = {
    "is": lambda v, vs: v is not None and v in vs,
    "is_not": lambda v, vs: v is None or v not in vs,
    "contains": lambda v, vs: v is not None and any(x in v for x in vs),
    "not_contains": lambda v, vs: v is None or not any(x in v for x in vs),
    "starts_with": lambda v, vs: v is not None and any(v.startswith(x) for x in vs),
    "matches": lambda v, vs: v is not None and re.search(vs[0], v) is not None,
    "set": lambda v, vs: v is not None,
    "not_set": lambda v, vs: v is None,
}


def events_of(summary):
    x = json.load(open(summary))["drill"]["snapshot"]["events"][0]
    d, t, out = x["dict"], 0, []
    for i, r in enumerate(x["rows"]):
        t += r[2]
        q = d[r[8]] if len(r) > 8 else ""
        out.append({"i": i, "v": d[r[0]], "s": d[r[1]], "t": t, "e": d[r[3]], "p": d[r[4]], "q": json.loads(q) if q else {}})
    return out


def filters(x):
    fs = list(x.get("props") or [])
    if x.get("prop"):
        fs.insert(0, {"key": x["prop"], "op": "is", "values": x.get("values", [])})
    return fs


def event_ok(e, name, fs):
    return e["e"] == name and all(OPS[f["op"]](e["q"].get(f["key"]), f.get("values") or []) for f in fs)


def did(evs, c):
    """An event condition (n = 1) over one visitor's events."""
    assert c["kind"] == "event" and c.get("n", 1) <= 1, c
    return any(event_ok(e, c["name"], filters(c)) for e in evs)


def reached(evs, steps):
    best = 0
    for a, e in enumerate(evs):
        if not event_ok(e, steps[0]["name"], filters(steps[0])):
            continue
        k, j = 1, a + 1
        while k < len(steps) and j < len(evs):
            if event_ok(evs[j], steps[k]["name"], filters(steps[k])):
                k += 1
            j += 1
        best = max(best, k)
        if best == len(steps):
            break
    return best


def main():
    sdir, counts_file = sys.argv[1], sys.argv[2]
    counts = json.load(open(counts_file))
    ok = True

    def check(label, got, page):
        nonlocal ok
        same = got == page
        ok &= same
        print(f"{label}: {got} (page {page}) {'SAME' if same else 'DIFFERENT'}")

    for ws, rec in counts["workspaces"].items():
        summary = json.load(open(f"{sdir}/{ws}.json"))
        tz = summary.get("time_zone") or (sys.argv[3] if len(sys.argv) > 3 else "UTC")
        zone = ZoneInfo(tz)
        evs = events_of(f"{sdir}/{ws}.json")
        rng = rec["plain"]["range"]
        day = lambda t: datetime.fromtimestamp(t, zone).strftime("%Y-%m-%d")
        by_v = {}
        for e in sorted((e for e in evs if rng["start"] <= day(e["t"]) <= rng["end"]), key=lambda e: (e["t"], e["i"])):
            by_v.setdefault(e["v"], []).append(e)
        print(f"{ws} ({tz}, {rng['start']}..{rng['end']}): {len(by_v)} visitors, {sum(len(v) for v in by_v.values())} events")
        check(f"{ws} all", len(by_v), rec["all"])
        ev, key = rec["event"], rec["key"]

        def drill(members, label, d):
            check(f"{label} Any {ev}", sum(1 for v in members if did(v, {"kind": "event", "name": ev})), d["any"])
            got = [sum(1 for v in members if did(v, {"kind": "event", "name": ev, "props": [{"key": key, "op": "is", "values": [x["value"]]}]})) for x in d["values"]]
            check(f"{label} {key} values {[x['value'] for x in d['values']]}", got, [x["visitors"] for x in d["values"]])

        drill(list(by_v.values()), f"{ws} drill 1", rec["drill_1"])
        two = [v for v in by_v.values() if all(did(v, c) for c in rec["drill_3"]["def"]["conditions"])]
        drill(two, f"{ws} drill 3 (among {len(two)})", rec["drill_3"])
        conds = rec["plain"]["def"]["conditions"]
        check(f"{ws} plain", [sum(1 for v in by_v.values() if all(did(v, c) for c in conds[:k])) for k in range(1, len(conds) + 1)], [r["visitors"] for r in rec["plain"]["column"]])
        for k in ("ordered", "starts_with"):
            o = rec.get(k)
            if not o:
                continue
            seq = next(c for c in o["def"]["conditions"] if c["kind"] == "sequence")
            assert len(o["def"]["conditions"]) == 1 and not seq.get("window") and not seq.get("scope"), o["def"]
            steps = seq["steps"]
            check(f"{ws} {k} {json.dumps([filters(s) for s in steps])}", [sum(1 for v in by_v.values() if reached(v, steps[:n]) >= n) for n in range(1, len(steps) + 1)], [r["visitors"] for r in o["column"]])
        sp = rec.get("split")
        if sp:
            seq = next(c for c in sp["def"]["conditions"] if c["kind"] == "sequence")
            steps, k = seq["steps"], sp["step"] - 1
            got = []
            for r in sp["rows"]:
                st = dict(steps[k])
                st["props"] = list(st.get("props") or []) + [{"key": sp["key"], "op": "is", "values": [r["value"]]}]
                trial = steps[:k] + [st] + steps[k + 1 :]
                got.append([sum(1 for v in by_v.values() if reached(v, trial[: k + 1]) >= k + 1), sum(1 for v in by_v.values() if reached(v, trial) >= len(trial))])
            check(f"{ws} step {sp['step']} split by {sp['key']} {[r['value'] for r in sp['rows']]} [visitors, reach last]", got, [[r["visitors"], r["last"]] for r in sp["rows"]])
    sys.exit(0 if ok else 1)


main()
