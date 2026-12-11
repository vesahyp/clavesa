"""Decode the packed event extract of a published workspace summary into CSV.

Usage: python3 -I scripts/segment-extract-csv.py <summary.json> <out.csv> [source key]

The packing is service.packedExtract: a dict of strings and rows of
[v, s, dt, e, p, h, c, dv, q] where dt is the time difference from the
row before. Written independently of the Go code, so a query on its CSV
checks the evaluator rather than repeating it.
"""
import csv
import json
import sys

src, out = sys.argv[1], sys.argv[2]
key = sys.argv[3] if len(sys.argv) > 3 else None
extracts = json.load(open(src))["drill"]["snapshot"]["events"]
x = next(e for e in extracts if key in (None, e["key"]))
d, t = x["dict"], 0
with open(out, "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["v", "s", "t", "e", "p", "h", "c", "dv", "q"])
    for r in x["rows"]:
        t += r[2]
        w.writerow([d[r[0]], d[r[1]], t, d[r[3]], d[r[4]], d[r[5]], d[r[6]], d[r[7]], d[r[8]]])
print(f"{x['key']}: {len(x['rows'])} events -> {out}")
