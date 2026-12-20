package com.projectsymphony.booking;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

public final class Main {
  private static final Logger LOG = Logger.getLogger(Main.class.getName());

  private Main() {}

  public static void main(String[] args) throws IOException {
    Config config = Config.fromEnvironment();
    HttpServer server = start(config);
    Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(1)));
    LOG.info("booking service started");
  }

  static HttpServer start(Config config) throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(config.port()), 0);
    server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    server.createContext("/health", exchange -> respond(exchange, 200, "{\"status\":\"ok\"}"));
    server.createContext("/ready", exchange -> respond(exchange, 200, "{\"status\":\"ready\"}"));
    server.createContext(
        "/metrics",
        exchange ->
            respond(exchange, 200, "# TYPE booking_service_up gauge\nbooking_service_up 1\n"));
    server.start();
    return server;
  }

  private static void respond(HttpExchange exchange, int status, String body) throws IOException {
    String requestId = exchange.getRequestHeaders().getFirst("X-Request-ID");
    if (requestId == null || !requestId.matches("[A-Za-z0-9._-]{1,128}")) {
      requestId = UUID.randomUUID().toString();
    }
    final String responseRequestId = requestId;
    exchange.getResponseHeaders().set("X-Request-ID", responseRequestId);
    exchange
        .getResponseHeaders()
        .set(
            "Content-Type",
            exchange.getRequestURI().getPath().equals("/metrics")
                ? "text/plain; version=0.0.4; charset=utf-8"
                : "application/json; charset=utf-8");
    byte[] bytes = (body + "\n").getBytes(StandardCharsets.UTF_8);
    exchange.sendResponseHeaders(status, bytes.length);
    try (var output = exchange.getResponseBody()) {
      output.write(bytes);
    }
    LOG.info(
        "{\"timestamp\":\""
            + Instant.now()
            + "\",\"request_id\":\""
            + responseRequestId
            + "\",\"path\":\""
            + exchange.getRequestURI().getPath()
            + "\",\"status\":"
            + status
            + "}");
  }
}
