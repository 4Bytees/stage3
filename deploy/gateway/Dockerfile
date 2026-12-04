FROM hashicorp/consul-template:0.39.1 AS consul-template

FROM nginx:1.27-alpine
RUN rm -f /etc/nginx/conf.d/default.conf
COPY deploy/gateway/nginx.conf /etc/nginx/conf.d/10_gateway.conf
COPY deploy/gateway/00_search_backend.conf /etc/nginx/conf.d/00_search_backend.conf
COPY deploy/gateway/search_backend.ctmpl /etc/consul-template/search_backend.ctmpl
COPY --from=consul-template /bin/consul-template /usr/local/bin/consul-template
ENV CONSUL_HTTP_ADDR="consul:8500"
EXPOSE 80
ENTRYPOINT ["consul-template", "-template=/etc/consul-template/search_backend.ctmpl:/etc/nginx/conf.d/00_search_backend.conf", "-exec=nginx -g 'daemon off;'", "-exec-reload-signal=SIGHUP"]
