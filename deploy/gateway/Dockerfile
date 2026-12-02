FROM hashicorp/consul-template:0.39.1 AS consul-template

FROM nginx:1.27-alpine
RUN rm -f /etc/nginx/conf.d/default.conf
COPY deploy/gateway/nginx.conf /etc/nginx/conf.d/10_gateway.conf
COPY deploy/gateway/00_search_backend.conf /etc/nginx/conf.d/00_search_backend.conf
COPY deploy/gateway/search_backend.ctmpl /etc/consul-template/search_backend.ctmpl
COPY deploy/gateway/entrypoint.sh /entrypoint.sh
COPY --from=consul-template /bin/consul-template /usr/local/bin/consul-template
RUN chmod +x /entrypoint.sh
EXPOSE 80
ENTRYPOINT ["/entrypoint.sh"]
