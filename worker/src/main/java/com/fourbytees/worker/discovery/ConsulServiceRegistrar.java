package com.fourbytees.worker.discovery;

import com.google.gson.Gson;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

public final class ConsulServiceRegistrar {
    private final String baseUrl;
    private final String serviceName;
    private final String serviceId;
    private final String advertiseHost;
    private final int advertisePort;
    private final HttpClient httpClient;
    private final Gson gson = new Gson();

    public ConsulServiceRegistrar(String consulHost, int consulPort, String serviceName, String serviceId,
                                  String advertiseHost, int advertisePort) {
        this(consulHost, consulPort, serviceName, serviceId, advertiseHost, advertisePort,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build());
    }

    ConsulServiceRegistrar(String consulHost, int consulPort, String serviceName, String serviceId,
                           String advertiseHost, int advertisePort, HttpClient httpClient) {
        this.baseUrl = "http://" + consulHost + ":" + consulPort;
        this.serviceName = serviceName;
        this.serviceId = serviceId;
        this.advertiseHost = advertiseHost;
        this.advertisePort = advertisePort;
        this.httpClient = httpClient;
    }

    public void register() {
        Map<String, Object> check = new LinkedHashMap<>();
        check.put("HTTP", "http://" + advertiseHost + ":" + advertisePort + "/ready");
        check.put("Interval", "2s");
        check.put("DeregisterCriticalServiceAfter", "10s");

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("Name", serviceName);
        payload.put("ID", serviceId);
        payload.put("Address", advertiseHost);
        payload.put("Port", advertisePort);
        payload.put("Check", check);

        send(HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/service/register"))
                .timeout(Duration.ofSeconds(5))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString(gson.toJson(payload)))
                .build(), "register");
    }

    public void deregister() {
        String encodedId = URLEncoder.encode(serviceId, StandardCharsets.UTF_8).replace("+", "%20");
        send(HttpRequest.newBuilder(URI.create(baseUrl + "/v1/agent/service/deregister/" + encodedId))
                .timeout(Duration.ofSeconds(5))
                .PUT(HttpRequest.BodyPublishers.noBody())
                .build(), "deregister");
    }

    private void send(HttpRequest request, String operation) {
        try {
            HttpResponse<Void> response = httpClient.send(request, HttpResponse.BodyHandlers.discarding());
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                throw new IllegalStateException("Consul " + operation + " returned HTTP " + response.statusCode());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while attempting to " + operation + " service in Consul", e);
        } catch (IOException e) {
            throw new IllegalStateException("Could not " + operation + " service in Consul", e);
        }
    }
}
