#!/usr/bin/env bash
# Sends every id of a file to the cluster, round-robin over the given nodes.
# Usage: scripts/seed.sh seed/book_ids.txt http://host1:7000 http://host2:7000 ...
set -euo pipefail
file="${1:?usage: seed.sh <ids-file> <node-url>...}"; shift
nodes=("$@"); [ ${#nodes[@]} -gt 0 ] || { echo "give at least one node url" >&2; exit 2; }
i=0
while read -r id; do
  [ -z "$id" ] && continue
  url="${nodes[$((i % ${#nodes[@]}))]}"
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$url/ingest/$id")
  echo "book $id -> $url : HTTP $code"
  i=$((i + 1))
done < "$file"
