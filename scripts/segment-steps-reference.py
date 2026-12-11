"""Count the funnels of make hosted-segment-steps-check independently.

Usage: python3 -I scripts/segment-steps-reference.py <summaries dir> <counts.json> [zone]

For each workspace in counts.json, reads its published summary
(<dir>/<workspace>.json), decodes the packed event extract (as
scripts/segment-extract-csv.py does), and counts each ordered funnel the
page showed: for every prefix of the steps, the visitors who did those
steps in that order, each step strictly after the one before, the last at
most the window after the first. Written apart from the Go code with its
own method (every occurrence of step 1 as a start, then the earliest
match of each later step), so it checks the evaluator rather than
repeating it.

Meaning as ADR-038: a page read is a pageview, or a session_start in a
session with no pageview; a pattern "/x/*" matches every page under /x/
and /x itself; days of the range are in the workspace's time zone.
"""
import json
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

WINDOWS = {"": 0, "1h": 3600, "1d": 86400, "7d": 7 * 86400, "30d": 30 * 86400}


def events_of(summary):
    x = json.load(open(summary))["drill"]["snapshot"]["events"][0]
    d, t, out = x["dict"], 0, []
    for i, r in enumerate(x["rows"]):
        t += r[2]
        out.append({"i": i, "v": d[r[0]], "s": d[r[1]], "t": t, "e": d[r[3]], "p": d[r[4]]})
    return out


def path_matches(pattern, p):
    if pattern == "":
        return True
    if pattern.endswith("*"):
        base = pattern[:-1]
        return p.startswith(base) or p == base.rstrip("/")
    return p == pattern


def step_matches(e, st, pv_sess):
    if st["kind"] == "pages":
        is_page = e["e"] == "pageview" or (e["e"] == "session_start" and e["s"] not in pv_sess)
        return is_page and path_matches(st.get("pattern", ""), e["p"])
    return e["e"] == st["name"] and not st.get("prop")


def reached(evs, steps, win, pv_sess):
    """The most steps done in order, trying every start."""
    best = 0
    for a, e in enumerate(evs):
        if not step_matches(e, steps[0], pv_sess):
            continue
        k, j = 1, a + 1
        while k < len(steps) and j < len(evs):
            f = evs[j]
            if (not win or f["t"] - e["t"] <= win) and step_matches(f, steps[k], pv_sess):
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
    for ws, rec in counts["workspaces"].items():
        summary = json.load(open(f"{sdir}/{ws}.json"))
        tz = summary.get("time_zone") or (sys.argv[3] if len(sys.argv) > 3 else "UTC")
        zone = ZoneInfo(tz)
        evs = events_of(f"{sdir}/{ws}.json")
        pv_sess = {e["s"] for e in evs if e["e"] == "pageview"}
        for key in ("ordered", "ordered_7d"):
            o = rec.get(key)
            if not o:
                continue
            rng = o["range"]
            day = lambda t: datetime.fromtimestamp(t, zone).strftime("%Y-%m-%d")
            inr = sorted((e for e in evs if rng["start"] <= day(e["t"]) <= rng["end"]), key=lambda e: (e["t"], e["i"]))
            by_v = {}
            for e in inr:
                by_v.setdefault(e["v"], []).append(e)
            seq = next(c for c in o["def"]["conditions"] if c["kind"] == "sequence")
            if any(c["kind"] != "sequence" for c in o["def"]["conditions"]) or seq.get("scope"):
                print(f"{ws} {key}: skipped (other conditions or a session scope)")
                continue
            win = WINDOWS[seq.get("window", "")]
            got = [sum(1 for v in by_v.values() if reached(v, seq["steps"][:k], win, pv_sess) >= k) for k in range(1, len(seq["steps"]) + 1)]
            ui = [r["visitors"] for r in o["column"]]
            same = got == ui and o["total"] == len(by_v)
            ok &= same
            print(f"{ws} {key} ({tz}, {rng['start']}..{rng['end']}): all {len(by_v)} (page {o['total']}), funnel {got} (page {ui}) {'SAME' if same else 'DIFFERENT'}")
    sys.exit(0 if ok else 1)


main()
