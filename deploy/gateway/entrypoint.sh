#!/bin/sh
set -eu

nginx
exec consul-template \
  -consul-addr="${CONSUL_ADDR:-consul:8500}" \
  -template="/etc/consul-template/search_backend.ctmpl:/etc/nginx/conf.d/00_search_backend.conf:nginx -s reload"
