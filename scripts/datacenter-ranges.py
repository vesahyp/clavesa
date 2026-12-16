#!/usr/bin/env python3
"""Regenerate runner/clavesa_bots_ranges_v4.txt, the datacenter IPv4 ranges
that clavesa_bots.is_datacenter() reads.

Source: the X4BNet lists_vpn datacenter list (AWS, GCP, Azure, OVH, Hetzner,
DigitalOcean and the hosting long tail), the list ecarbrowser has used since
2026-06. The CIDRs are merged into sorted "start end" integer ranges, so the
lookup in the runner is one bisect with the standard library only.

Run with `make datacenter-ranges`, then commit the file: the next runner
image build carries it. Not on any hot path.
"""

import ipaddress
import sys
import urllib.request
from datetime import date
from pathlib import Path

SOURCE_URL = "https://raw.githubusercontent.com/X4BNet/lists_vpn/main/output/datacenter/ipv4.txt"
OUT = Path(__file__).resolve().parents[1] / "runner" / "clavesa_bots_ranges_v4.txt"


def main() -> int:
    with urllib.request.urlopen(SOURCE_URL, timeout=60) as resp:
        text = resp.read().decode()
    ranges = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        try:
            net = ipaddress.ip_network(line, strict=False)
        except ValueError:
            continue
        if net.version == 4:
            ranges.append((int(net.network_address), int(net.broadcast_address)))
    ranges.sort()
    merged = []
    for start, end in ranges:
        if merged and start <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    if len(merged) < 1000:
        print(f"only {len(merged)} ranges from {SOURCE_URL}: refusing to write", file=sys.stderr)
        return 1
    body = "".join(f"{s} {e}\n" for s, e in merged)
    OUT.write_text(f"# Generated {date.today().isoformat()} from {SOURCE_URL}\n{body}")
    covered = sum(e - s + 1 for s, e in merged)
    print(f"wrote {len(merged)} ranges ({len(ranges)} CIDRs, {covered / 2**32:.1%} of IPv4) to {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
