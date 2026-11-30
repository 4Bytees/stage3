#!/usr/bin/env python3
"""Prints the node x task matrix (who executed what) from any worker of the cluster.

Usage: scripts/node_task_matrix.py http://host:7000 [--csv]
The ledger is cluster-wide, so asking one node is enough.
"""
import json
import sys
import urllib.request


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    base = sys.argv[1].rstrip("/")
    as_csv = "--csv" in sys.argv[2:]
    with urllib.request.urlopen(base + "/internal/ledger/matrix", timeout=10) as r:
        data = json.load(r)
    types, nodes, matrix = data["types"], data["nodes"], data["matrix"]
    rows = [["node"] + types + ["total"]]
    for node in nodes:
        counts = [matrix[node].get(t, 0) for t in types]
        rows.append([node] + counts + [sum(counts)])
    if as_csv:
        for row in rows:
            print(",".join(str(c) for c in row))
        return
    widths = [max(len(str(r[i])) for r in rows) for i in range(len(rows[0]))]
    for n, row in enumerate(rows):
        print("  ".join(str(c).ljust(widths[i]) for i, c in enumerate(row)))
        if n == 0:
            print("  ".join("-" * w for w in widths))
    print(f"\n{data['total']} tasks recorded")


if __name__ == "__main__":
    main()
