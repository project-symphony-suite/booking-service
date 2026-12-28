package com.projectsymphony.booking;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.Strictness;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.logging.Logger;
import org.jspecify.annotations.Nullable;

public final class Main {
  private static final Logger LOG = Logger.getLogger(Main.class.getName());
  private static final ConcurrentHashMap<String, Booking> BOOKINGS = new ConcurrentHashMap<>();

  private record Booking(String id, String listingId, String userId, String status) {
    Booking withStatus(String next) {
      return new Booking(id, listingId, userId, next);
    }

    String json() {
      return JSON.toJson(this);
    }
  }

  private Main() {}

  private static final Gson JSON = new GsonBuilder().setStrictness(Strictness.STRICT).create();

  public static void main(String[] args) throws IOException {
    Runnable shutdown = launch(Config.fromEnvironment(), System.getenv());
    Runtime.getRuntime().addShutdownHook(new Thread(shutdown));
    LOG.info("booking service started");
  }

  static Runnable launch(Config config, java.util.Map<String, String> env) throws IOException {
    String prefix = env.getOrDefault("SAGA_TOPIC_PREFIX", "");
    if (!prefix.matches("[a-zA-Z0-9._-]{0,100}")) {
      throw new IllegalArgumentException("Invalid SAGA_TOPIC_PREFIX");
    }
    var cleanup = new java.util.ArrayDeque<Runnable>();
    Runnable shutdown = () -> cleanup.forEach(Runnable::run);
    try {
      String databaseUrl = env.get("BOOKING_DATABASE_URL");
      String brokers = env.get("KAFKA_BOOTSTRAP_SERVERS");
      @Nullable PostgresBookingRepository repository =
          databaseUrl == null || databaseUrl.isBlank()
              ? null
              : new PostgresBookingRepository(
                  databaseUrl,
                  env.get("REDIS_URL"),
                  Integer.parseInt(env.getOrDefault("BOOKING_HOLD_SECONDS", "900")));
      if (repository != null) {
        cleanup.push(repository::close);
      }
      var relay =
          OutboxRelay.start(repository == null ? null : repository.dataSource(), brokers, prefix);
      if (relay != null) {
        cleanup.push(relay::close);
        var payments =
            new PaymentConsumer(
                java.util.Objects.requireNonNull(repository),
                java.util.Objects.requireNonNull(brokers),
                prefix);
        cleanup.push(payments::close);
      }
      if (repository != null) {
        var expiry = Executors.newSingleThreadScheduledExecutor();
        cleanup.push(expiry::shutdownNow);
        var sweep =
            expiry.scheduleWithFixedDelay(
                () -> expireBatch(repository::expireNext),
                0,
                1,
                java.util.concurrent.TimeUnit.SECONDS);
        cleanup.push(() -> sweep.cancel(true));
      }
      HttpServer server = start(config, repository, env);
      cleanup.push(() -> server.stop(1));
      return shutdown;
    } catch (IOException | RuntimeException failure) {
      shutdown.run();
      throw failure;
    }
  }

  @FunctionalInterface
  interface Expiration {
    boolean expireNext() throws SQLException;
  }

  static void expireBatch(Expiration expiration) {
    try {
      for (int i = 0; i < 100 && !Thread.currentThread().isInterrupted(); i++) {
        if (!expiration.expireNext()) {
          break;
        }
      }
    } catch (SQLException | RuntimeException failure) {
      LOG.warning("Booking expiration failed. Retrying on next sweep.");
    }
  }

  static HttpServer start(
      Config config,
      @Nullable PostgresBookingRepository repository,
      java.util.Map<String, String> environment)
      throws IOException {
    Access access = new Access(environment);
    HttpServer server = HttpServer.create(new InetSocketAddress(config.port()), 0);
    server.setExecutor(Thread.ofVirtual()::start);
    server.createContext("/health", exchange -> respond(exchange, 200, "{\"status\":\"ok\"}"));
    server.createContext(
        "/ready",
        exchange -> {
          boolean ready = repository == null || repository.ready();
          respond(
              exchange,
              ready ? 200 : 503,
              ready ? "{\"status\":\"ready\"}" : "{\"status\":\"unavailable\"}");
        });
    server.createContext(
        "/metrics",
        exchange ->
            respond(exchange, 200, "# TYPE booking_service_up gauge\nbooking_service_up 1\n"));
    server.createContext(
        "/v1/bookings",
        exchange -> {
          var decision = access.guest(exchange.getRequestHeaders());
          UUID owner = decision.subject();
          if (owner == null) {
            respond(exchange, decision.status(), "{\"error\":\"access_denied\"}");
            return;
          }
          String path = exchange.getRequestURI().getPath();
          if (path.equals("/v1/bookings") && exchange.getRequestMethod().equals("POST")) {
            byte[] bytes = exchange.getRequestBody().readNBytes(8193);
            if (bytes.length > 8192) {
              respond(exchange, 413, "{\"error\":\"body_too_large\"}");
              return;
            }
            JsonObject body;
            try {
              body = JSON.fromJson(new String(bytes, StandardCharsets.UTF_8), JsonObject.class);
            } catch (JsonParseException invalid) {
              respond(exchange, 400, "{\"error\":\"invalid_json\"}");
              return;
            }
            if (body == null) {
              respond(exchange, 400, "{\"error\":\"invalid_json\"}");
              return;
            }
            String listingId = jsonString(body, "listingId"), userId = jsonString(body, "userId");
            if (listingId == null
                || listingId.isBlank()
                || listingId.length() > 100
                || userId == null
                || userId.isBlank()
                || userId.length() > 100) {
              respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
              return;
            }
            if (repository != null) {
              try {
                String key = exchange.getRequestHeaders().getFirst("Idempotency-Key");
                String checkIn = jsonString(body, "checkIn");
                String checkOut = jsonString(body, "checkOut");
                if (checkIn == null || checkOut == null) {
                  respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
                  return;
                }
                if (!CanonicalUuid.parse(userId).equals(owner)) {
                  respond(exchange, 403, "{\"error\":\"forbidden\"}");
                  return;
                }
                var result =
                    repository.create(
                        key,
                        CanonicalUuid.parse(listingId),
                        owner,
                        LocalDate.parse(checkIn),
                        LocalDate.parse(checkOut));
                respond(exchange, result.status(), result.body());
              } catch (PostgresIdempotencyStore.Conflict exception) {
                respond(exchange, 409, "{\"error\":\"idempotency_conflict\"}");
              } catch (IllegalArgumentException | DateTimeException exception) {
                respond(exchange, 400, "{\"error\":\"invalid_booking\"}");
              } catch (SQLException exception) {
                respond(exchange, 503, "{\"error\":\"booking_store_unavailable\"}");
              }
              return;
            }
            if (!owner.toString().equalsIgnoreCase(userId)) {
              respond(exchange, 403, "{\"error\":\"forbidden\"}");
              return;
            }
            Booking booking =
                new Booking(UUID.randomUUID().toString(), listingId, owner.toString(), "confirmed");
            BOOKINGS.put(booking.id(), booking);
            respond(exchange, 201, booking.json());
            return;
          }
          if (path.startsWith("/v1/bookings/")) {
            String tail = path.substring("/v1/bookings/".length());
            boolean cancel = tail.endsWith("/cancel");
            String id = cancel ? tail.substring(0, tail.length() - 7) : tail;
            if (repository != null) {
              try {
                UUID bookingId = CanonicalUuid.parse(id);
                if ((cancel && exchange.getRequestMethod().equals("POST"))
                    || (!cancel && exchange.getRequestMethod().equals("GET"))) {
                  var result =
                      cancel
                          ? repository.cancel(bookingId, owner)
                          : repository.find(bookingId, owner);
                  respond(exchange, result.status(), result.body());
                } else {
                  respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
                }
              } catch (IllegalArgumentException exception) {
                respond(exchange, 404, "{\"error\":\"booking_not_found\"}");
              } catch (SQLException exception) {
                respond(exchange, 503, "{\"error\":\"booking_store_unavailable\"}");
              }
              return;
            }
            Booking booking = BOOKINGS.get(id);
            if (booking == null || !booking.userId().equals(owner.toString())) {
              respond(exchange, 404, "{\"error\":\"booking_not_found\"}");
              return;
            }
            if (cancel && exchange.getRequestMethod().equals("POST")) {
              Booking updated = booking.withStatus("cancelled");
              BOOKINGS.put(id, updated);
              respond(exchange, 200, updated.json());
              return;
            }
            if (!cancel && exchange.getRequestMethod().equals("GET")) {
              respond(exchange, 200, booking.json());
              return;
            }
          }
          respond(exchange, 405, "{\"error\":\"method_not_allowed\"}");
        });
    server.createContext(
        "/v1/listings/",
        exchange -> {
          var decision = access.guest(exchange.getRequestHeaders());
          UUID owner = decision.subject();
          if (owner == null) {
            respond(exchange, decision.status(), "{\"error\":\"access_denied\"}");
            return;
          }
          String path = exchange.getRequestURI().getPath();
          if (exchange.getRequestMethod().equals("GET") && path.endsWith("/availability")) {
            respond(exchange, 200, "{\"available\":true}");
            return;
          }
          respond(exchange, 404, "{\"error\":\"listing_not_found\"}");
        });
    server.start();
    return server;
  }

  private static @Nullable String jsonString(JsonObject body, String key) {
    var value = body.get(key);
    return value != null && value.isJsonPrimitive() && value.getAsJsonPrimitive().isString()
        ? value.getAsString()
        : null;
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
