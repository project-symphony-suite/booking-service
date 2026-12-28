package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;

final class HttpEndpointsTest {
  @Test
  void bookingCanBeCreatedReadAndCancelledInMemory() throws Exception {
    int port = availablePort();
    HttpServer server = Main.start(new Config(port), null, AccessFixture.env(java.util.Map.of()));
    try (HttpClient client = HttpClient.newHttpClient()) {
      HttpRequest create =
          HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/bookings"))
              .header("Content-Type", "application/json")
              .header("Authorization", AccessFixture.guest())
              .POST(
                  HttpRequest.BodyPublishers.ofString(
                      "{\"listingId\":\"listing-1\",\"userId\":\"aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee\"}"))
              .build();
      HttpResponse<String> created = client.send(create, HttpResponse.BodyHandlers.ofString());
      assertEquals(201, created.statusCode());
      java.util.regex.Matcher idMatcher =
          java.util.regex.Pattern.compile("\\\"id\\\":\\\"([^\\\"]+)\\\"").matcher(created.body());
      assertTrue(idMatcher.find());
      String id = idMatcher.group(1);
      assertEquals(200, get(client, port, "/v1/listings/test/availability").statusCode());
      assertEquals(404, get(client, port, "/v1/bookings/missing").statusCode());
      assertEquals(405, get(client, port, "/v1/bookings/" + id + "/cancel").statusCode());
      var invalid =
          HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/v1/bookings/" + id))
              .header("Authorization", AccessFixture.guest())
              .DELETE()
              .build();
      assertEquals(405, client.send(invalid, HttpResponse.BodyHandlers.discarding()).statusCode());
      assertEquals(200, get(client, port, "/v1/bookings/" + id).statusCode());
      HttpRequest cancel =
          HttpRequest.newBuilder(
                  URI.create("http://127.0.0.1:" + port + "/v1/bookings/" + id + "/cancel"))
              .header("Authorization", AccessFixture.guest())
              .POST(HttpRequest.BodyPublishers.noBody())
              .build();
      HttpResponse<String> cancelled = client.send(cancel, HttpResponse.BodyHandlers.ofString());
      assertEquals(200, cancelled.statusCode());
      assertTrue(cancelled.body().contains("cancelled"));
    } finally {
      server.stop(0);
    }
  }

  @Test
  void healthAndReadinessIncludeRequestIdsAndMetricsAreExposed() throws Exception {
    int port = availablePort();
    try (HttpClient client = HttpClient.newHttpClient()) {
      HttpServer server = Main.start(new Config(port), null, AccessFixture.env(java.util.Map.of()));
      try {
        HttpResponse<String> health = get(client, port, "/health");
        assertEquals(200, health.statusCode());
        assertEquals("{\"status\":\"ok\"}\n", health.body());
        assertTrue(health.headers().firstValue("X-Request-ID").isPresent());
        assertEquals(
            "application/json; charset=utf-8",
            health.headers().firstValue("Content-Type").orElseThrow());

        HttpResponse<String> ready = get(client, port, "/ready");
        assertEquals(200, ready.statusCode());
        assertTrue(ready.body().contains("ready"));

        HttpResponse<String> metrics = get(client, port, "/metrics");
        assertEquals(200, metrics.statusCode());
        assertTrue(metrics.body().contains("booking_service_up 1"));
      } finally {
        server.stop(0);
      }
    }
  }

  private static HttpResponse<String> get(HttpClient client, int port, String path)
      throws IOException, InterruptedException {
    HttpRequest request =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .header("X-Request-ID", "test-123")
            .header("Authorization", AccessFixture.guest())
            .GET()
            .build();
    return client.send(request, HttpResponse.BodyHandlers.ofString());
  }

  private static int availablePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
