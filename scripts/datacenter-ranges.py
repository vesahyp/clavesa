#!/usr/bin/env python3
"""Regenerate runner/clavesa_bots_ranges_v4.txt, the datacenter IPv4 ranges
that clavesa_bots.is_datacenter() reads.

Source: the X4BNet lists_vpn datacenter list (AWS, GCP, Azure, OVH, Hetzner,
DigitalOcean and the hosting long tail), the list ecarbrowser has used since
2026-06. The CIDRs are merged into sorted "start end" integer ranges, so the
lookup in the runner is one bisect with the standard library only.

EXTRA_CIDRS adds hosting ranges the X4BNet list does not hold, each with
its source (the registry's whois) in a comment.

Apple's iCloud Private Relay egress ranges are cut out. Relay runs on
Akamai, Cloudflare and Fastly, so the X4BNet list holds about half of
Apple's egress prefixes (22011 of 41855 on 2026-12-16), and every Safari
user with Private Relay on would look like a datacenter visitor.

The script refuses to write a list with fewer than 1000 ranges or one that
covers more than 15% of IPv4 (9.5% on 2026-12-16): a source that broke or
grew a consumer network would flag real people.

Run with `make datacenter-ranges`, then commit the file: the next runner
image build carries it. Not on any hot path.
"""

import ipaddress
import sys
import urllib.request
from datetime import date
from pathlib import Path

SOURCE_URL = "https://raw.githubusercontent.com/X4BNet/lists_vpn/main/output/datacenter/ipv4.txt"
APPLE_RELAY_URL = "https://mask-api.icloud.com/egress-ip-ranges.csv"
MAX_COVERAGE = 0.15
# Hosting ranges the X4BNet list misses. One line each, with its source.
EXTRA_CIDRS = (
    # EGIHosting (ARIN OrgId EGNL-1, NetName EGN-23,
    # https://rdap.arin.net/registry/ip/172.120.0.0). A passive Chrome
    # session from 172.120.244.33 counted as a visitor on kirja.tienoo.com
    # on 2026-12-19.
    "172.120.0.0/15",
)
OUT = Path(__file__).resolve().parents[1] / "runner" / "clavesa_bots_ranges_v4.txt"


def fetch(url: str) -> str:
    with urllib.request.urlopen(url, timeout=120) as resp:
        return resp.read().decode()


def v4_ranges(cidrs) -> list[tuple[int, int]]:
    """The IPv4 CIDRs among cidrs as (start, end) integers; the rest skipped."""
    out = []
    for c in cidrs:
        try:
            net = ipaddress.ip_network(c.strip(), strict=False)
        except ValueError:
            continue
        if net.version == 4:
            out.append((int(net.network_address), int(net.broadcast_address)))
    return out


def merge(ranges) -> list[list[int]]:
    merged: list[list[int]] = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1] + 1:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return merged


def subtract(ranges, holes) -> list[list[int]]:
    """ranges minus holes; both sorted and merged."""
    out, j = [], 0
    for start, end in ranges:
        while j < len(holes) and holes[j][1] < start:
            j += 1
        k, cur = j, start
        while k < len(holes) and holes[k][0] <= end:
            if holes[k][0] > cur:
                out.append([cur, holes[k][0] - 1])
            cur = max(cur, holes[k][1] + 1)
            k += 1
        if cur <= end:
            out.append([cur, end])
    return out


def check(merged) -> str:
    """'' when the list is fit to write, else why not."""
    covered = sum(e - s + 1 for s, e in merged)
    if len(merged) < 1000:
        return f"only {len(merged)} ranges"
    if covered / 2**32 > MAX_COVERAGE:
        return f"the list covers {covered / 2**32:.1%} of IPv4, over {MAX_COVERAGE:.0%}"
    return ""


def main() -> int:
    lines = [ln for ln in fetch(SOURCE_URL).splitlines() if ln.strip() and not ln.startswith("#")]
    ranges = v4_ranges(lines) + v4_ranges(EXTRA_CIDRS)
    # egress-ip-ranges.csv: prefix,country,region,city per line.
    relay_cidrs = v4_ranges(ln.split(",", 1)[0] for ln in fetch(APPLE_RELAY_URL).splitlines())
    if len(relay_cidrs) < 10000:
        print(f"only {len(relay_cidrs)} Apple relay IPv4 prefixes from {APPLE_RELAY_URL}: refusing to write",
              file=sys.stderr)
        return 1
    relay = merge(relay_cidrs)
    merged = subtract(merge(ranges), relay)
    why = check(merged)
    if why:
        print(f"{why} from {SOURCE_URL}: refusing to write", file=sys.stderr)
        return 1
    body = "".join(f"{s} {e}\n" for s, e in merged)
    OUT.write_text(f"# Generated {date.today().isoformat()} from {SOURCE_URL} plus EXTRA_CIDRS "
                   f"(scripts/datacenter-ranges.py) minus {APPLE_RELAY_URL}\n{body}")
    covered = sum(e - s + 1 for s, e in merged)
    print(f"wrote {len(merged)} ranges ({len(ranges)} CIDRs, {len(relay_cidrs)} Apple relay prefixes cut, "
          f"{covered / 2**32:.1%} of IPv4) to {OUT}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
