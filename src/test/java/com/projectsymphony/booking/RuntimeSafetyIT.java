package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.UUID;
import org.junit.jupiter.api.Test;

final class RuntimeSafetyIT {

  @Test
  void duplicateRequestsAreSerializedWithoutCache() throws Exception {
    String database = System.getenv("BOOKING_DATABASE_URL");
    String key = UUID.randomUUID().toString();
    try (var store =
            new PostgresIdempotencyStore(database.replace("postgres:", "postgresql:"), "");
        var tasks = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
      var calls = new java.util.concurrent.atomic.AtomicInteger();
      PostgresIdempotencyStore.Work work =
          connection ->
              new PostgresIdempotencyStore.Result(201, Integer.toString(calls.incrementAndGet()));
      for (String bad : java.util.List.of(" ", "x".repeat(201))) {
        assertThrows(IllegalArgumentException.class, () -> store.execute(bad, "request", work));
      }
      try {
        var start = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.Callable<PostgresIdempotencyStore.Result> run =
            () -> {
              start.await();
              return store.execute(key, "request", work);
            };
        var a = tasks.submit(run);
        var c = tasks.submit(run);
        start.countDown();
        assertEquals(
            a.get(10, java.util.concurrent.TimeUnit.SECONDS),
            c.get(10, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(1, calls.get());
        assertThrows(
            PostgresIdempotencyStore.Conflict.class, () -> store.execute(key, "different", work));
      } finally {
        try (var conn = store.dataSource().getConnection();
            var delete =
                conn.prepareStatement("DELETE FROM idempotency_records WHERE idempotency_key=?")) {
          delete.setString(1, key);
          delete.executeUpdate();
        }
      }
    }
  }

  private static int send(HttpClient client, String method, String path, String body)
      throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(path))
            .timeout(java.time.Duration.ofSeconds(5))
            .header("X-Request-ID", "bad id")
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  @Test
  void rejectsMalformedAndUnavailableRequests() throws Exception {
    int port;
    try (var socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    try (var repository =
            new PostgresBookingRepository(System.getenv("BOOKING_DATABASE_URL"), null);
        var client = HttpClient.newHttpClient()) {
      var server = Main.start(new Config(port), repository);
      String host = "http://127.0.0.1:" + port;
      String api = host + "/v1/bookings";
      String create = api + "";
      try {
        assertEquals(200, send(client, "GET", host + "/ready", ""));
        assertEquals(405, send(client, "GET", create, ""));
        assertEquals(404, send(client, "GET", api + "/invalid", ""));
        String missing = api + "/" + UUID.randomUUID();
        assertEquals(404, send(client, "GET", missing, ""));
        assertEquals(405, send(client, "POST", missing, ""));
        assertEquals(413, send(client, "POST", create, "x".repeat(8193)));
        for (String body :
            new String[] {
              "",
              "null",
              "{",
              "[]",
              "{}",
              "{\"listingId\":12}",
              "{\"listingId\":{}}",
              "{\"listingId\":\" \"}",
              "{\"listingId\":\"" + "x".repeat(101) + "\"}",
              "{\"listingId\":\"x\"}",
              "{\"listingId\":\"x\",\"userId\":\" \"}",
              "{\"listingId\":\"x\",\"userId\":\"" + "x".repeat(101) + "\"}",
              "{\"listingId\":\"x\",\"userId\":\"y\"}",
              "{\"listingId\":\"x\",\"userId\":\"y\",\"checkIn\":\"2030-01-01\"}",
              "{\"listingId\":\"x\",\"userId\":\"y\",\"checkIn\":\"invalid\",\"checkOut\":\"invalid\"}"
            }) {
          assertEquals(400, send(client, "POST", create, body), body);
        }

        assertEquals(405, send(client, "GET", missing + "/cancel", ""));
        assertEquals(404, send(client, "POST", missing + "/cancel", ""));
        assertEquals(404, send(client, "GET", host + "/v1/listings/foo", ""));
        assertEquals(404, send(client, "POST", host + "/v1/listings/foo/availability", ""));
        repository.dataSource().close();
        assertEquals(503, send(client, "GET", host + "/ready", ""));
        assertEquals(503, send(client, "GET", missing, ""));
      } finally {
        server.stop(0);
      }
    }
  }
}
