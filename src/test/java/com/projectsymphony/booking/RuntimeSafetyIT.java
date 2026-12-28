package com.projectsymphony.booking;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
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
      assertThrows(IllegalArgumentException.class, () -> store.execute(null, "request", work));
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
            .header("Authorization", AccessFixture.guest())
            .method(method, HttpRequest.BodyPublishers.ofString(body))
            .build();
    return client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode();
  }

  private static int postWithKey(HttpClient client, String path, String body) throws Exception {
    var request =
        HttpRequest.newBuilder(URI.create(path))
            .timeout(java.time.Duration.ofSeconds(5))
            .header("Idempotency-Key", UUID.randomUUID().toString())
            .header("Authorization", AccessFixture.guest())
            .POST(HttpRequest.BodyPublishers.ofString(body))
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
      var server = Main.start(new Config(port), repository, AccessFixture.env(java.util.Map.of()));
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
        // A database call would return 503. Reject aliases before any lookup or write.
        String shortId = "1-1-1-1-1";
        assertEquals(404, send(client, "GET", api + "/" + shortId, ""));
        assertEquals(404, send(client, "POST", api + "/" + shortId + "/cancel", ""));
        String valid = "AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE";
        String template =
            """
            {"listingId":"%s","userId":"%s","checkIn":"2031-01-01","checkOut":"2031-01-02"}
            """;
        for (String payload :
            new String[] {template.formatted(shortId, valid), template.formatted(valid, shortId)}) {
          assertEquals(400, postWithKey(client, create, payload));
        }
        assertEquals(503, postWithKey(client, create, template.formatted(valid, valid)));

        String body =
            "{\"listingId\":\""
                + UUID.randomUUID()
                + "\",\"userId\":\""
                + AccessFixture.USER
                + "\",\"checkIn\":\"2031-01-01\",\"checkOut\":\"2031-01-02\"}";
        var request =
            HttpRequest.newBuilder(URI.create(create))
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .header("Authorization", AccessFixture.guest())
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        assertEquals(
            503, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        assertEquals(503, send(client, "GET", host + "/ready", ""));
        assertEquals(503, send(client, "GET", missing, ""));
      } finally {
        server.stop(0);
      }
    }
  }

  private static Config port() throws Exception {
    try (var socket = new ServerSocket(0)) {
      return new Config(socket.getLocalPort());
    }
  }

  @Test
  void validatesStartupAndReleasesListener() throws Exception {
    Config config = port();
    String database = System.getenv("BOOKING_DATABASE_URL");
    assertThrows(
        IllegalArgumentException.class,
        () -> Main.launch(config, Map.of("SAGA_TOPIC_PREFIX", "invalid/")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            Main.launch(config, Map.of("BOOKING_DATABASE_URL", database, "REDIS_URL", "%invalid")));
    for (Map<String, String> env :
        List.of(
            Map.<String, String>of(),
            Map.of("BOOKING_DATABASE_URL", " "),
            Map.of("BOOKING_DATABASE_URL", database, "KAFKA_BOOTSTRAP_SERVERS", " "))) {
      Runnable stop = Main.launch(config, env);
      try (var client = HttpClient.newHttpClient()) {
        assertEquals(200, send(client, "GET", "http://localhost:" + config.port() + "/ready", ""));
        assertThrows(java.net.BindException.class, () -> Main.launch(config, env));
      } finally {
        stop.run();
      }
    }
  }

  @Test
  void publishesPendingWorkInIsolatedSchemaAndStops() throws Exception {
    String database = System.getenv("BOOKING_DATABASE_URL");
    String schema = "launch_" + UUID.randomUUID().toString().replace("-", "");
    String scoped = database + (database.contains("?") ? "&" : "?") + "currentSchema=" + schema;
    String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String prefix = "test." + schema + ".";
    var topics =
        List.of(
            prefix + "ps.payment.v1", prefix + "ps.booking.v1", prefix + "ps.booking.v1.saga.dlq");
    try (var admin = Admin.create(Map.of("bootstrap.servers", brokers));
        var store = new PostgresIdempotencyStore(database, null);
        var conn = store.dataSource().getConnection();
        var sql = conn.createStatement()) {
      admin
          .createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
          .all()
          .get(20, TimeUnit.SECONDS);
      try {
        sql.execute("CREATE SCHEMA " + schema);
        try {
          sql.execute("SET search_path TO " + schema);
          sql.execute("CREATE TABLE bookings (LIKE public.bookings INCLUDING DEFAULTS)");
          sql.execute(
              "CREATE TABLE booking_outbox (LIKE public.booking_outbox INCLUDING DEFAULTS INCLUDING IDENTITY)");
          sql.execute(
              "INSERT INTO booking_outbox (aggregate_id,event_type,payload) VALUES (gen_random_uuid(),'booking.created','{}')");
          Runnable stop =
              Main.launch(
                  port(),
                  Map.of(
                      "BOOKING_DATABASE_URL",
                      scoped,
                      "KAFKA_BOOTSTRAP_SERVERS",
                      brokers,
                      "SAGA_TOPIC_PREFIX",
                      prefix));
          try {
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (true) {
              try (var rows =
                  sql.executeQuery("SELECT published_at IS NOT NULL FROM booking_outbox")) {
                assertTrue(rows.next());
                if (rows.getBoolean(1)) {
                  break;
                }
              }
              assertTrue(System.nanoTime() < limit, "relay failed to acknowledge");
              Thread.sleep(50);
            }
          } finally {
            stop.run();
          }
        } finally {
          sql.execute("RESET search_path");
          sql.execute("DROP SCHEMA " + schema + " CASCADE");
        }
      } finally {
        admin.deleteTopics(topics).all().get(20, TimeUnit.SECONDS);
      }
    }
  }

  @Test
  void missingBrokerFailsWithBoundedAcknowledgmentError() {
    try (var publisher = new KafkaPublisher("127.0.0.1:1", "test.booking.unavailable")) {
      assertThrows(java.io.IOException.class, () -> publisher.send("unavailable", "{}"));
    }
  }

  @Test
  void shutdownInterruptsRetryWhenDatabaseIsUnavailable() throws Exception {
    String database = System.getenv("BOOKING_DATABASE_URL");
    String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    var attempted = new java.util.concurrent.CountDownLatch(1);
    var listener =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord entry) {
            if (entry.getMessage().startsWith("Outbox unavailable")) {
              attempted.countDown();
            }
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    var logger = java.util.logging.Logger.getLogger(OutboxRelay.class.getName());
    logger.addHandler(listener);
    try (var store = new PostgresIdempotencyStore(database, null)) {
      var pool = store.dataSource();
      pool.close();
      try (var relay = OutboxRelay.start(pool, brokers, "test." + UUID.randomUUID() + ".")) {
        assertTrue(attempted.await(10, TimeUnit.SECONDS));
      }
    } finally {
      logger.removeHandler(listener);
    }
  }

  @Test
  void interruptedShutdownCancelsBlockedDelivery() throws Exception {
    cancelBlockedDelivery(false);
    cancelBlockedDelivery(true);
  }

  private static void cancelBlockedDelivery(boolean databaseFailure) throws Exception {
    String brokers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    String prefix = "test." + UUID.randomUUID() + ".";
    String topic = prefix + "ps.payment.v1";
    var started = new java.util.concurrent.CountDownLatch(1);
    var release = new java.util.concurrent.CountDownLatch(1);
    var stopped = new java.util.concurrent.CountDownLatch(1);
    PaymentHandler blocked =
        outcome -> {
          started.countDown();
          try {
            release.await();
          } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            stopped.countDown();
            if (databaseFailure) {
              throw new java.sql.SQLException("cancelled", ex);
            }
            throw new IllegalStateException("cancelled", ex);
          }
        };
    try (var admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
      admin
          .createTopics(List.of(new NewTopic(topic, 1, (short) 1)))
          .all()
          .get(20, TimeUnit.SECONDS);
      try (var publisher = new KafkaPublisher(brokers, topic)) {
        var consumer = new PaymentConsumer(blocked, brokers, prefix);
        try {
          var event = PaymentEnvelopeValidationTest.event();
          publisher.send(event.get("aggregate_id").getAsString(), event.toString());
          assertTrue(started.await(20, TimeUnit.SECONDS));
          Thread.currentThread().interrupt();
          try {
            consumer.close();
          } finally {
            assertTrue(Thread.interrupted());
          }
          assertTrue(stopped.await(5, TimeUnit.SECONDS));
        } finally {
          release.countDown();
          consumer.close();
        }
      } finally {
        admin.deleteTopics(List.of(topic)).all().get(20, TimeUnit.SECONDS);
      }
    }
  }
}
