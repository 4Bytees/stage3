#!/usr/bin/env bash
# End-to-end smoke test against a running cluster.
# Usage: scripts/e2e_local.sh http://localhost:7001 http://localhost:7002 http://localhost:7003
# The FIRST url must be a node with the index+search roles.
set -euo pipefail
nodes=("$@"); [ ${#nodes[@]} -gt 0 ] || { echo "usage: e2e_local.sh <node-url>..." >&2; exit 2; }
search="${nodes[0]}"
here="$(cd "$(dirname "$0")/.." && pwd)"
want=$(grep -c . "$here/seed/book_ids.txt")

echo "== whoami"; for n in "${nodes[@]}"; do curl -s "$n/whoami" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d["nodeId"], d["roles"], "cluster size", d["cluster"]["size"])'; done
echo "== seeding $want books"; "$here/scripts/seed.sh" "$here/seed/book_ids.txt" "${nodes[@]}" >/dev/null

echo "== waiting for downloads and indexing (max 300 s)"
for _ in $(seq 1 150); do
  down=$(curl -s "$search/ingest/list" 2>/dev/null | python3 -c 'import sys,json; print(json.load(sys.stdin)["count"])' 2>/dev/null || echo 0)
  idx=$(curl -s "$search/internal/index/status" | python3 -c 'import sys,json; print(json.load(sys.stdin)["books_indexed"])' 2>/dev/null || echo 0)
  echo "downloaded=$down indexed=$idx / $want"
  [ "$idx" -ge "$want" ] && break
  sleep 2
done
[ "$idx" -ge "$want" ] || { echo "FAIL: not all books indexed"; exit 1; }

echo "== ready"; curl -s -o /dev/null -w 'GET /ready -> HTTP %{http_code}\n' "$search/ready"
echo "== search"; curl -s "$search/search?q=love" | head -c 400; echo
echo "== duplicate enqueue is idempotent"
first=$(head -1 "$here/seed/book_ids.txt")
curl -s -X POST "$search/ingest/$first"; echo
echo "== node x task matrix"; python3 "$here/scripts/node_task_matrix.py" "$search"
echo "OK"
