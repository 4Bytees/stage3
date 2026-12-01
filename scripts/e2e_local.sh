#!/usr/bin/env bash
# End-to-end smoke test against a running cluster (supports both homogeneous and split-role Design A / Design B stacks).
# Usage: scripts/e2e_local.sh http://localhost:7001 http://localhost:7002 http://localhost:7003 [http://localhost:7004]
set -euo pipefail
nodes=("$@"); [ ${#nodes[@]} -gt 0 ] || { echo "usage: e2e_local.sh <node-url>..." >&2; exit 2; }
here="$(cd "$(dirname "$0")/.." && pwd)"
want=$(grep -c . "$here/seed/book_ids.txt")

crawl_nodes=()
index_node=""
search_nodes=()
backend_name=""

echo "== whoami"
for n in "${nodes[@]}"; do
  info=$(curl -sf "$n/whoami")
  python3 -c 'import sys,json; d=json.loads(sys.argv[1]); print(d["nodeId"], d["roles"], "backend=" + d["indexBackend"], "cluster size", d["cluster"]["size"])' "$info"
  roles_csv=$(python3 -c 'import sys,json; print(",".join(json.loads(sys.argv[1])["roles"]))' "$info")
  bname=$(python3 -c 'import sys,json; print(json.loads(sys.argv[1])["indexBackend"])' "$info")
  [ -z "$backend_name" ] && backend_name="$bname"
  case ",$roles_csv," in *,crawl,*) crawl_nodes+=("$n") ;; esac
  case ",$roles_csv," in *,index,*) [ -z "$index_node" ] && index_node="$n" ;; esac
  case ",$roles_csv," in *,search,*) search_nodes+=("$n") ;; esac
done

[ ${#crawl_nodes[@]} -gt 0 ] || crawl_nodes=("${nodes[0]}")
[ -n "$index_node" ] || index_node="${nodes[0]}"
[ ${#search_nodes[@]} -gt 0 ] || search_nodes=("${nodes[0]}")
primary_crawl="${crawl_nodes[0]}"
primary_search="${search_nodes[0]}"

echo "== seeding $want books across crawl nodes: ${crawl_nodes[*]}"
"$here/scripts/seed.sh" "$here/seed/book_ids.txt" "${crawl_nodes[@]}" >/dev/null

echo "== waiting for downloads and indexing (max 300 s)"
idx=0
for _ in $(seq 1 150); do
  down=$(curl -s "$primary_crawl/ingest/list" 2>/dev/null | python3 -c 'import sys,json; print(json.load(sys.stdin)["count"])' 2>/dev/null || echo 0)
  idx=$(curl -s "$index_node/internal/index/status" 2>/dev/null | python3 -c 'import sys,json; print(json.load(sys.stdin)["books_indexed"])' 2>/dev/null || echo 0)
  echo "downloaded=$down indexed=$idx / $want"
  [ "$idx" -ge "$want" ] && break
  sleep 2
done
[ "$idx" -ge "$want" ] || { echo "FAIL: not all books indexed"; exit 1; }

echo "== waiting for search nodes to become /ready"
for sn in "${search_nodes[@]}"; do
  ready_code=0
  for _ in $(seq 1 30); do
    ready_code=$(curl -s -o /dev/null -w '%{http_code}' "$sn/ready" || echo 0)
    [ "$ready_code" = "200" ] && break
    sleep 2
  done
  echo "GET $sn/ready -> HTTP $ready_code"
  [ "$ready_code" = "200" ] || { echo "FAIL: search node $sn not ready"; curl -s "$sn/ready"; echo; exit 1; }
done

echo "== search"
for sn in "${search_nodes[@]}"; do
  curl -sf "$sn/search?q=love" | head -c 400; echo
done

if [ "$backend_name" = "hazelcast" ]; then
  echo "== hazelcast partition diagnostics"
  curl -sf "$primary_search/internal/index/partitions" | python3 -c '
import sys, json
d = json.load(sys.stdin)
print("backupCount=", d["backupCount"], "booksIndexed=", d["booksIndexed"], "termsIndexed=", d["termsIndexed"],
      "localReads=", d["localReads"], "remoteReads=", d["remoteReads"], "remoteReadRatio=", d["remoteReadRatio"],
      "partitionLostCount=", d["partitionLostCount"], "partitionsByMember=", d["partitionsByMember"])
'
fi

echo "== duplicate enqueue is idempotent"
first=$(head -1 "$here/seed/book_ids.txt")
curl -s -X POST "$primary_crawl/ingest/$first"; echo
echo "== node x task matrix"; python3 "$here/scripts/node_task_matrix.py" "$primary_search"
echo "OK"
